/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * P2 rolling upgrade Jepsen harness support (--nemesis upgrade; docs/design-cluster-data.md §10.6, §14.1, E37, E38).
 *
 * Included by jepsen_cluster.c right after cluster_r10.h. Uses its node table, views, admin calls, EC/R9 helpers,
 * and histories.
 */
#ifndef JEPSEN_CLUSTER_UPGRADE_H
#define JEPSEN_CLUSTER_UPGRADE_H

#include "cprepare.h"
#include "cupgrade.h"
#include "raft/raft.h"

/* ---- Upgrade options & runtime state (opt_upgrade_bin / opt_upgrade_cli declared in jepsen_cluster.c) */
static char upg_cli_bin[PATH_MAX];
static char upg_base_bin[MAXN][PATH_MAX];

static _Atomic int upg_completed;
static int upg_finished; /* 1 once `tsdb cluster upgrade finish` returned 0 */
static unsigned upg_nodes_upgraded;
static unsigned upg_kills;
static unsigned upg_transfers;
static unsigned upg_rollbacks;
static unsigned upg_rules_before_checked;
static unsigned upg_rules_after_checked;
static int upg_refused_old_ok;
static int64_t upg_t_start_ms;

struct upg_member_json {
    uint32_t id;
    char state[24];
    uint32_t max_level;
    uint32_t rules_mask;
    int prepared;
};

struct upg_status_json {
    uint32_t cluster_version;
    uint32_t self_level;
    int mixed_builds;
    uint32_t prepared_node;
    int prepared_ready;
    uint32_t nmembers;
    struct upg_member_json members[MAXN];
};

static uint32_t upg_base_level = 1u;
static uint32_t upg_target_level = 2u;

static const char *upg_default_base_bin(void)
{
    const char *e = getenv("TSDBD");
    return (e && *e) ? e : "./build/tsdbd";
}

static const char *upg_default_cli_bin(void)
{
    const char *e = getenv("TSDB_CLI");
    return (e && *e) ? e : "./build/tsdb";
}

static void upg_set_node_bin(int idx, const char *path)
{
    size_t len = strlen(path);
    if (len >= sizeof nodes[idx].bin_path)
        die(2, "upgrade: binary path too long for node %d: %s", idx, path);
    pthread_mutex_lock(&tbl_mu);
    memcpy(nodes[idx].bin_path, path, len + 1);
    pthread_mutex_unlock(&tbl_mu);
}

static int upg_run_cli(char *const argv[], char *out, size_t out_cap, int timeout_ms);

static uint32_t upg_probe_level(const char *bin_path)
{
    char out[512] = "";
    char *argv[] = {(char *)bin_path, "--compat", NULL};
    int rc = upg_run_cli(argv, out, sizeof out, 5000);
    if (rc != 0)
        die(2, "upgrade: %s --compat failed (rc=%d): %s", bin_path, rc, out);
    unsigned d = 0, m = 0, p = 0, lvl = 0;
    if (sscanf(out, "compat %u %u %u level %u", &d, &m, &p, &lvl) != 4 || lvl == 0)
        die(2, "upgrade: unexpected --compat output from %s: %s", bin_path, out);
    return (uint32_t)lvl;
}

static void upg_resolve_bins(void)
{
    for (int i = 0; i < nn; i++) {
        const char *b = nodes[i].bin_path[0] ? nodes[i].bin_path : upg_default_base_bin();
        snprintf(upg_base_bin[i], sizeof upg_base_bin[i], "%s", b);
        if (access(upg_base_bin[i], X_OK) != 0)
            die(2, "upgrade: base binary for node %d is not executable: %s (%s)", i, upg_base_bin[i],
                strerror(errno));
        if (nodes[i].bin_path[0]) {
            uint32_t lvl = upg_probe_level(upg_base_bin[i]);
            if (lvl > upg_view_max_level)
                upg_view_max_level = lvl;
        }
    }
    if (!(nemeses & N_UPGRADE))
        return;

    if (!opt_upgrade_bin[0]) {
        const char *e = getenv("TSDBD_UPGRADE");
        if (e && *e)
            snprintf(opt_upgrade_bin, sizeof opt_upgrade_bin, "%s", e);
        else if (access("./build-upgrade/bump/tsdbd", X_OK) == 0)
            snprintf(opt_upgrade_bin, sizeof opt_upgrade_bin, "./build-upgrade/bump/tsdbd");
        else
            die(2, "upgrade: --nemesis upgrade requires --upgrade-bin PATH (or ./build-upgrade/bump/tsdbd)");
    }
    if (access(opt_upgrade_bin, X_OK) != 0)
        die(2, "upgrade: --upgrade-bin is not executable: %s (%s)", opt_upgrade_bin, strerror(errno));

    upg_base_level = upg_probe_level(upg_base_bin[0]);
    upg_target_level = upg_probe_level(opt_upgrade_bin);
    if (upg_target_level <= upg_base_level)
        die(2, "upgrade: --upgrade-bin (%s, level %u) must have higher level than base (%s, level %u)",
            opt_upgrade_bin, upg_target_level, upg_base_bin[0], upg_base_level);
    upg_view_max_level = upg_target_level;

    if (opt_upgrade_cli[0]) {
        snprintf(upg_cli_bin, sizeof upg_cli_bin, "%s", opt_upgrade_cli);
    } else {
        const char *slash = strrchr(opt_upgrade_bin, '/');
        char sib[PATH_MAX];
        if (slash) {
            size_t dirlen = (size_t)(slash - opt_upgrade_bin);
            if (dirlen + 6 < sizeof sib) {
                memcpy(sib, opt_upgrade_bin, dirlen);
                snprintf(sib + dirlen, sizeof sib - dirlen, "/tsdb");
            } else {
                sib[0] = '\0';
            }
        } else {
            sib[0] = '\0';
        }
        if (sib[0] && access(sib, X_OK) == 0)
            snprintf(upg_cli_bin, sizeof upg_cli_bin, "%s", sib);
        else
            snprintf(upg_cli_bin, sizeof upg_cli_bin, "%s", upg_default_cli_bin());
    }
    if (access(upg_cli_bin, X_OK) != 0)
        die(2, "upgrade: --upgrade-cli is not executable: %s (%s)", upg_cli_bin, strerror(errno));
}

/* Execute CLI subprocess capturing stdout+stderr; returns exit code (0..255), or -1 on timeout/spawn error. */
static int upg_run_cli(char *const argv[], char *out, size_t out_cap, int timeout_ms)
{
    int pfd[2];
    if (pipe2(pfd, O_CLOEXEC) != 0)
        die(2, "upgrade: pipe2: %s", strerror(errno));
    pid_t pid = fork();
    if (pid < 0) {
        close(pfd[0]);
        close(pfd[1]);
        die(2, "upgrade: fork: %s", strerror(errno));
    }
    if (pid == 0) {
        dup2(pfd[1], 1);
        dup2(pfd[1], 2);
        close(pfd[0]);
        close(pfd[1]);
        execv(argv[0], argv);
        _exit(127);
    }
    close(pfd[1]);
    size_t len = 0;
    int64_t t0 = now_ms();
    for (;;) {
        int rem = timeout_ms - (int)(now_ms() - t0);
        if (rem <= 0) {
            signal_child(pid, SIGKILL);
            while (waitpid(pid, NULL, 0) < 0 && errno == EINTR) {
            }
            close(pfd[0]);
            if (out && out_cap > 0)
                out[len < out_cap ? len : out_cap - 1] = '\0';
            return -1;
        }
        struct pollfd pf = {.fd = pfd[0], .events = POLLIN};
        int pr = poll(&pf, 1, rem > 250 ? 250 : rem);
        if (pr < 0) {
            if (errno == EINTR)
                continue;
            break;
        }
        if (pr > 0) {
            char tmp[2048];
            ssize_t r = read(pfd[0], tmp, sizeof tmp);
            if (r == 0)
                break;
            if (r < 0) {
                if (errno == EINTR)
                    continue;
                break;
            }
            if (out && out_cap > 1 && len + 1 < out_cap) {
                size_t cp = (size_t)r;
                if (cp > out_cap - 1 - len)
                    cp = out_cap - 1 - len;
                memcpy(out + len, tmp, cp);
                len += cp;
            }
        }
    }
    close(pfd[0]);
    if (out && out_cap > 0)
        out[len < out_cap ? len : out_cap - 1] = '\0';
    int st = 0;
    while (waitpid(pid, &st, 0) < 0) {
        if (errno != EINTR)
            return -1;
    }
    if (WIFEXITED(st))
        return WEXITSTATUS(st);
    if (WIFSIGNALED(st))
        return 128 + WTERMSIG(st);
    return -1;
}

static const char *upg_json_skip_ws(const char *p, const char *end)
{
    while (p < end && (*p == ' ' || *p == '\t' || *p == '\n' || *p == '\r'))
        p++;
    return p;
}

static const char *upg_json_skip_str(const char *p, const char *end)
{
    if (p >= end || *p != '"')
        return p;
    p++;
    while (p < end) {
        if (*p == '\\' && p + 1 < end) {
            p += 2;
            continue;
        }
        if (*p == '"')
            return p + 1;
        p++;
    }
    return end;
}

static const char *upg_json_skip_val(const char *p, const char *end)
{
    p = upg_json_skip_ws(p, end);
    if (p >= end)
        return end;
    if (*p == '"')
        return upg_json_skip_str(p, end);
    if (*p == '{' || *p == '[') {
        char open_c = *p, close_c = (*p == '{') ? '}' : ']';
        int depth = 1;
        p++;
        while (p < end && depth > 0) {
            if (*p == '"')
                p = upg_json_skip_str(p, end);
            else {
                if (*p == open_c)
                    depth++;
                else if (*p == close_c)
                    depth--;
                p++;
            }
        }
        return p;
    }
    while (p < end && *p != ',' && *p != '}' && *p != ']' && *p != ' ' && *p != '\t' && *p != '\n' && *p != '\r')
        p++;
    return p;
}

/* Locate a key at depth 1 inside JSON object [obj_start, obj_end) (after opening '{'). Returns pointer to value. */
static const char *upg_json_obj_key(const char *obj_start, const char *obj_end, const char *key)
{
    size_t klen = strlen(key);
    const char *p = upg_json_skip_ws(obj_start, obj_end);
    if (p < obj_end && *p == '{')
        p++;
    while (p < obj_end) {
        p = upg_json_skip_ws(p, obj_end);
        if (p >= obj_end || *p == '}')
            break;
        if (*p == ',') {
            p++;
            continue;
        }
        if (*p != '"')
            break;
        const char *ks = p + 1;
        const char *ke = upg_json_skip_str(p, obj_end);
        if (ke <= ks)
            break;
        size_t got_len = (size_t)(ke - ks - 1);
        p = upg_json_skip_ws(ke, obj_end);
        if (p >= obj_end || *p != ':')
            break;
        p = upg_json_skip_ws(p + 1, obj_end);
        if (got_len == klen && memcmp(ks, key, klen) == 0)
            return p;
        p = upg_json_skip_val(p, obj_end);
    }
    return NULL;
}

static int upg_json_u32(const char *v, const char *end, uint32_t *out)
{
    v = upg_json_skip_ws(v, end);
    if (v >= end || *v < '0' || *v > '9')
        return -1;
    char *e = NULL;
    unsigned long val = strtoul(v, &e, 10);
    if (!e || e == v)
        return -1;
    *out = (uint32_t)val;
    return 0;
}

static int upg_json_bool(const char *v, const char *end, int *out)
{
    v = upg_json_skip_ws(v, end);
    if (end - v >= 4 && !memcmp(v, "true", 4)) {
        *out = 1;
        return 0;
    }
    if (end - v >= 5 && !memcmp(v, "false", 5)) {
        *out = 0;
        return 0;
    }
    return -1;
}

static int upg_json_str(const char *v, const char *end, char *out, size_t cap)
{
    v = upg_json_skip_ws(v, end);
    if (v >= end || *v != '"')
        return -1;
    const char *e = upg_json_skip_str(v, end);
    if (e <= v + 1 || *(e - 1) != '"')
        return -1;
    size_t n = (size_t)(e - v - 2);
    if (n >= cap)
        n = cap - 1;
    memcpy(out, v + 1, n);
    out[n] = '\0';
    return 0;
}

static int upg_parse_status_json(const char *json, struct upg_status_json *out)
{
    memset(out, 0, sizeof *out);
    const char *p = strchr(json, '{');
    if (!p)
        return -1;
    const char *end = upg_json_skip_val(p, json + strlen(json));
    if (end <= p || *(end - 1) != '}')
        return -1;

    const char *v;
    if (!(v = upg_json_obj_key(p, end, "cluster_version")) || upg_json_u32(v, end, &out->cluster_version) != 0)
        return -1;
    if (!(v = upg_json_obj_key(p, end, "self_level")) || upg_json_u32(v, end, &out->self_level) != 0)
        return -1;
    if (!(v = upg_json_obj_key(p, end, "mixed_builds")) || upg_json_bool(v, end, &out->mixed_builds) != 0)
        return -1;

    v = upg_json_obj_key(p, end, "prepared");
    if (!v)
        return -1;
    v = upg_json_skip_ws(v, end);
    if (v < end && *v == '{') {
        const char *pend = upg_json_skip_val(v, end);
        const char *pn = upg_json_obj_key(v, pend, "node");
        const char *pr = upg_json_obj_key(v, pend, "ready");
        if (!pn || upg_json_u32(pn, pend, &out->prepared_node) != 0 || !pr ||
            upg_json_bool(pr, pend, &out->prepared_ready) != 0)
            return -1;
    } else if (end - v >= 4 && !memcmp(v, "null", 4)) {
        out->prepared_node = 0;
        out->prepared_ready = 0;
    } else {
        return -1;
    }

    v = upg_json_obj_key(p, end, "members");
    if (!v)
        return -1;
    v = upg_json_skip_ws(v, end);
    if (v >= end || *v != '[')
        return -1;
    const char *mend = upg_json_skip_val(v, end);
    const char *mp = v + 1;
    while (mp < mend && out->nmembers < MAXN) {
        mp = upg_json_skip_ws(mp, mend);
        if (mp >= mend || *mp == ']')
            break;
        if (*mp == ',') {
            mp++;
            continue;
        }
        if (*mp != '{')
            return -1;
        const char *el_end = upg_json_skip_val(mp, mend);
        struct upg_member_json *m = &out->members[out->nmembers++];
        const char *fv;
        if (!(fv = upg_json_obj_key(mp, el_end, "id")) || upg_json_u32(fv, el_end, &m->id) != 0)
            return -1;
        if (!(fv = upg_json_obj_key(mp, el_end, "state")) ||
            upg_json_str(fv, el_end, m->state, sizeof m->state) != 0)
            return -1;
        if (!(fv = upg_json_obj_key(mp, el_end, "max_level")) || upg_json_u32(fv, el_end, &m->max_level) != 0)
            return -1;
        if (!(fv = upg_json_obj_key(mp, el_end, "rules_mask")) || upg_json_u32(fv, el_end, &m->rules_mask) != 0)
            return -1;
        if (!(fv = upg_json_obj_key(mp, el_end, "prepared")) || upg_json_bool(fv, el_end, &m->prepared) != 0)
            return -1;
        mp = el_end;
    }
    if (out->nmembers == 0)
        return -1;
    return 0;
}

static int upg_fetch_status(int node_idx, struct upg_status_json *out, char *err, size_t err_cap)
{
    int pp = 0;
    node_snap(node_idx, NULL, NULL, &pp);
    if (pp <= 0) {
        if (err && err_cap)
            snprintf(err, err_cap, "node %d has no peer port", node_idx);
        return -1;
    }
    char addr[64];
    snprintf(addr, sizeof addr, "127.0.0.1:%d", pp);
    char buf[32768];
    char *argv[] = {upg_cli_bin, "cluster", "upgrade", "status", addr, "--secret-file", secret_path, "--json", NULL};
    int rc = upg_run_cli(argv, buf, sizeof buf, 15000);
    if (rc != 0) {
        if (err && err_cap)
            snprintf(err, err_cap, "upgrade status rc=%d: %.200s", rc, buf);
        return -1;
    }
    if (upg_parse_status_json(buf, out) != 0) {
        if (err && err_cap)
            snprintf(err, err_cap, "malformed upgrade status JSON: %.200s", buf);
        return -1;
    }
    return 0;
}

static void upg_check_status_rules(const struct upg_status_json *st, int node_idx, int expect_bit0, int fatal,
                                  int *bad_out)
{
    *bad_out = 0;
    if (st->nmembers == 0) {
        if (fatal)
            die(1, "upgrade: node %d upgrade status --json returned 0 members", node_idx);
        *bad_out = 1;
        return;
    }
    if (!expect_bit0) {
        if (st->cluster_version >= upg_target_level)
            die(1, "upgrade: cluster_version is %" PRIu32 " on node %d before upgrade finish", st->cluster_version,
                node_idx);
        for (uint32_t k = 0; k < st->nmembers; k++) {
            const struct upg_member_json *m = &st->members[k];
            if ((m->rules_mask & 1u) != 0) {
                die(1,
                    "upgrade: rules bit 0 (rules_mask=0x%" PRIx32 ") reported for member %" PRIu32
                    " on node %d before upgrade finish (cluster_version=%" PRIu32 ")",
                    m->rules_mask, m->id, node_idx, st->cluster_version);
            }
        }
    } else {
        if (st->cluster_version < upg_target_level) {
            if (fatal)
                die(1, "upgrade: cluster_version is %" PRIu32 " on node %d after upgrade finish (want >= %" PRIu32 ")",
                    st->cluster_version, node_idx, upg_target_level);
            *bad_out = 1;
            return;
        }
        for (uint32_t k = 0; k < st->nmembers; k++) {
            const struct upg_member_json *m = &st->members[k];
            if (!strcmp(m->state, "up") && (m->rules_mask & 1u) == 0) {
                if (fatal)
                    die(1,
                        "upgrade: UP member %" PRIu32 " reported rules_mask=0x%" PRIx32
                        " (missing rules bit 0) on node %d after upgrade finish",
                        m->id, m->rules_mask, node_idx);
                *bad_out = 1;
                return;
            }
        }
    }
}

/* Query every UP server via `upgrade status --json`:
 *   expect_bit0 == 0 (before finish): NO server may report rules bit 0 on any member (dies immediately on violation).
 *   expect_bit0 == 1 (after finish):  EVERY UP server MUST report cluster_version >= target and (rules & 1) != 0 on
 *                                     every UP member (returns -1 if not yet propagated, or dies if fatal != 0). */
static int upg_check_rules_all(int expect_bit0, int fatal)
{
    int queried = 0;
    for (int i = 0; i < nn; i++) {
        if (nodes[i].dead_for_good || node_paused(i))
            continue;
        pid_t pid = 0;
        int pp = 0;
        node_snap(i, &pid, NULL, &pp);
        if (pid <= 0 || pp <= 0)
            continue;
        struct upg_status_json st;
        char err[256] = "";
        int got = 0;
        for (int tries = 0; tries < 10; tries++) {
            if (upg_fetch_status(i, &st, err, sizeof err) == 0) {
                got = 1;
                break;
            }
            usleep(100000);
        }
        if (!got) {
            if (fatal)
                die(1, "upgrade: node %d upgrade status --json failed: %s", i, err);
            return -1;
        }
        queried++;
        int bad = 0;
        upg_check_status_rules(&st, i, expect_bit0, fatal, &bad);
        if (bad)
            return -1;
    }
    if (!queried) {
        if (fatal)
            die(1, "upgrade: no UP server available for upgrade status --json");
        return -1;
    }
    if (!expect_bit0)
        upg_rules_before_checked++;
    else
        upg_rules_after_checked++;
    return 0;
}

static void upg_wait_rules_all(int expect_bit0, int max_ms)
{
    for (int64_t t0 = now_ms(); now_ms() - t0 < max_ms; hold_ms(200)) {
        check_unexpected_exits();
        if (upg_check_rules_all(expect_bit0, 0) == 0)
            return;
    }
    upg_check_rules_all(expect_bit0, 1);
}

static int upg_pick_peer_except(int exclude_i)
{
    int fallback = -1;
    for (int i = 0; i < nn; i++) {
        if (i == exclude_i || nodes[i].dead_for_good || node_paused(i))
            continue;
        pid_t pid = 0;
        int pp = 0;
        node_snap(i, &pid, NULL, &pp);
        if (pid <= 0 || pp <= 0)
            continue;
        struct view v;
        if (view_get(i, &v, 1000) == 0) {
            int is_lead = (v.st.role == RAFT_LEADER_ROLE && v.st.mode == CLUSTER_MODE_CORE);
            view_free(&v);
            if (is_lead)
                return i;
            if (fallback < 0)
                fallback = i;
        }
    }
    return fallback >= 0 ? fallback : (exclude_i == 0 ? 1 : 0);
}

/* Picks the next node to upgrade in E38's order: non-voters first, then non-leader voters, then the Raft leader last. */
static int upg_pick_next(const int upgraded[MAXN], int *out_i, int *out_tier)
{
    int peer = upg_pick_peer_except(-1);
    struct view v;
    if (view_get(peer, &v, 3000) != 0)
        return -1;
    raft_config cfg;
    memset(&cfg, 0, sizeof cfg);
    int have_cfg = v.m.config_len && raft_config_decode(v.m.config, v.m.config_len, &cfg);
    uint32_t rlead_id = v.st.leader;
    view_free(&v);
    if (!have_cfg || !rlead_id)
        return -1;

    int kvr_lead_i = -1;
    if (want_rep) {
        struct rrec rr;
        if (rep_rec_get(&rr) == 0)
            kvr_lead_i = rr.leader;
    }

    int best_i = -1, best_tier = 99, best_kvr_pen = 99;
    for (int i = 0; i < nn; i++) {
        if (upgraded[i] || nodes[i].dead_for_good)
            continue;
        uint32_t nid = atomic_load(&nodes[i].id);
        int is_voter = 0;
        for (uint32_t k = 0; k < cfg.n; k++) {
            if (cfg.m[k].id == nid && !cfg.m[k].learner) {
                is_voter = 1;
                break;
            }
        }
        int tier = !is_voter ? 0 : (nid != rlead_id) ? 1 : 2;
        int kvr_pen = (i == kvr_lead_i) ? 1 : 0;
        if (tier < best_tier || (tier == best_tier && kvr_pen < best_kvr_pen)) {
            best_i = i;
            best_tier = tier;
            best_kvr_pen = kvr_pen;
        }
    }
    if (best_i < 0)
        return -1;
    *out_i = best_i;
    *out_tier = best_tier;
    return 0;
}

static void upg_run_node_prepare(int peer_i, uint32_t target_nid, const char *to_bin)
{
    char nid_s[32];
    snprintf(nid_s, sizeof nid_s, "%" PRIu32, target_nid);
    int64_t t0 = now_ms();
    char out[4096] = "";
    int rc = -1;
    for (;;) {
        int cur_peer = upg_pick_peer_except(-1);
        if (cur_peer < 0)
            cur_peer = peer_i;
        int pp = 0;
        node_snap(cur_peer, NULL, NULL, &pp);
        if (pp > 0) {
            char addr[64];
            snprintf(addr, sizeof addr, "127.0.0.1:%d", pp);
            char *argv[] = {upg_cli_bin, "cluster", "node",  "prepare",    addr, nid_s,
                            "--to",      (char *)to_bin, "--secret-file", secret_path, NULL};
            rc = upg_run_cli(argv, out, sizeof out, 15000);
            if (rc == 0)
                return;
        }
        if (now_ms() - t0 > 30000)
            die(1, "upgrade: tsdb cluster node prepare %" PRIu32 " --to %s failed (rc=%d): %s", target_nid, to_bin, rc,
                out);
        check_unexpected_exits();
        hold_ms(300);
    }
}

static void upg_wait_prepared_ready(int target_i, uint32_t target_nid, int inject_kill9_drain, int *did_kill9_drain)
{
    if (inject_kill9_drain && did_kill9_drain && !*did_kill9_drain) {
        /* Kill -9 the current Raft leader (if distinct from target_i) while target_i is prepared, then restart it
         * quickly so a new Raft leader resumes cprepare_duty from committed metadata. */
        int rl_i = -1;
        int peer = upg_pick_peer_except(target_i);
        struct view v;
        if (peer >= 0 && view_get(peer, &v, 2000) == 0) {
            int idx = idx_of_id(v.st.leader);
            if (idx >= 0 && idx != target_i)
                rl_i = idx;
            view_free(&v);
        }
        if (rl_i >= 0) {
            ev("upgrade: kill -9 Raft leader node %d during node %d prepare drain", rl_i, target_i);
            if (want_users)
                ju_fault(rl_i);
            int kst = stop_node(rl_i, SIGKILL);
            if (WIFSIGNALED(kst) && WTERMSIG(kst) == SIGKILL)
                upg_kills++;
            hold_ms(300);
            restart_node(rl_i);
            *did_kill9_drain = 1;
        }
    }

    int64_t t0 = now_ms();
    int64_t last_full_chk = 0;
    for (;;) {
        check_unexpected_exits();
        if (!upg_finished && now_ms() - last_full_chk >= 1000) {
            upg_check_rules_all(0, 1);
            last_full_chk = now_ms();
        }
        int q = upg_pick_peer_except(-1);
        struct upg_status_json st;
        char err[256] = "";
        if (q >= 0 && upg_fetch_status(q, &st, err, sizeof err) == 0) {
            if (!upg_finished) {
                int bad = 0;
                upg_check_status_rules(&st, q, 0, 1, &bad);
            }
            if (st.prepared_node == target_nid && st.prepared_ready)
                return;
        }
        if (now_ms() - t0 > 60000)
            die(1, "upgrade: node %d (id %" PRIu32 ") did not reach prepared.ready=true within 60 s (%s)", target_i,
                target_nid, err);
        hold_ms(200);
    }
}

static void upg_wait_node_back(int target_i, uint32_t target_nid, uint32_t want_level, int exact_level)
{
    int64_t t0 = now_ms();
    int64_t last_full_chk = 0;
    int good_settle = 0;
    for (;;) {
        check_unexpected_exits();
        if (!upg_finished && now_ms() - last_full_chk >= 1000) {
            upg_check_rules_all(0, 1);
            last_full_chk = now_ms();
        }
        int q = upg_pick_peer_except(-1);
        struct upg_status_json st;
        char err[256] = "";
        int status_ok = 0;
        if (q >= 0 && upg_fetch_status(q, &st, err, sizeof err) == 0) {
            if (!upg_finished) {
                int bad = 0;
                upg_check_status_rules(&st, q, 0, 1, &bad);
            }
            if (st.prepared_node == 0) {
                for (uint32_t k = 0; k < st.nmembers; k++) {
                    const struct upg_member_json *m = &st.members[k];
                    if (m->id != target_nid)
                        continue;
                    int lvl_ok = exact_level ? (m->max_level == want_level) : (m->max_level >= want_level);
                    if (!strcmp(m->state, "up") && lvl_ok)
                        status_ok = 1;
                    break;
                }
            }
        }
        int isr_ok = 1;
        if (want_rep) {
            uint64_t ver = 0;
            isr_ok = (rep_isr_mask(&ver) == rep_full_mask());
        }
        char why[256] = "";
        if (status_ok && isr_ok && settled_once(why, sizeof why) == 0) {
            if (++good_settle >= 2)
                return;
        } else {
            good_settle = 0;
        }
        if (now_ms() - t0 > 60000)
            die(1,
                "upgrade: node %d (id %" PRIu32 ") did not rejoin / clear prepared within 60 s (status_ok=%d, isr_ok=%d, "
                "why=%s, err=%s)",
                target_i, target_nid, status_ok, isr_ok, why, err);
        hold_ms(200);
    }
}

static void upg_upgrade_one(int target_i, const char *to_bin, uint32_t want_level, int exact_level,
                            int inject_kill9_catchup, int inject_kill9_drain, int *did_kill9_drain)
{
    uint32_t target_nid = atomic_load(&nodes[target_i].id);
    int peer_i = upg_pick_peer_except(target_i);
    ev("upgrade: node %d (id %" PRIu32 ") -> %s", target_i, target_nid, to_bin);
    upg_run_node_prepare(peer_i, target_nid, to_bin);
    upg_wait_prepared_ready(target_i, target_nid, inject_kill9_drain, did_kill9_drain);

    /* Confirm target_i is no longer Raft leader before stopping it cleanly. */
    struct view v;
    if (view_get(target_i, &v, 2000) == 0) {
        int still_lead = (v.st.role == RAFT_LEADER_ROLE && v.st.mode == CLUSTER_MODE_CORE);
        view_free(&v);
        if (still_lead)
            die(1, "upgrade: node %d still reports Raft leader when prepared.ready=true", target_i);
    }

    if (want_users)
        ju_fault(target_i);
    int wst = stop_node(target_i, SIGTERM);
    if (!(WIFEXITED(wst) && WEXITSTATUS(wst) == 0))
        die(1, "upgrade: node %d did not stop cleanly on SIGTERM (status 0x%x)", target_i, wst);

    upg_set_node_bin(target_i, to_bin);

    int sst = 0;
    if (start_node(target_i, NULL, &sst) != 0)
        die(1, "upgrade: node %d failed to start on %s (status 0x%x, log %s)", target_i, to_bin, sst,
            nodes[target_i].log);
    restarts++;

    if (inject_kill9_catchup) {
        hold_ms(100);
        ev("upgrade: kill -9 node %d during catch-up", target_i);
        if (want_users)
            ju_fault(target_i);
        int kst = stop_node(target_i, SIGKILL);
        if (WIFSIGNALED(kst) && WTERMSIG(kst) == SIGKILL)
            upg_kills++;
        hold_ms(400);
        if (start_node(target_i, NULL, &sst) != 0)
            die(1, "upgrade: node %d failed to restart after catch-up kill -9 (status 0x%x, log %s)", target_i, sst,
                nodes[target_i].log);
        restarts++;
    }

    upg_wait_node_back(target_i, target_nid, want_level, exact_level);
    ev("upgrade: node %d (id %" PRIu32 ") back UP and prepared cleared", target_i, target_nid);
}

static void upg_transfer_kvr(int to_i)
{
    uint32_t to_id = atomic_load(&nodes[to_i].id);
    uint8_t body[16];
    size_t bl = cluster_volume_force_encode(rep_number, to_id, body);
    int64_t t0 = now_ms();
    int rc = -1;
    for (;;) {
        rc = admin_any(CLUSTER_OP_VOLUME_TRANSFER, body, bl, 20000);
        if (rc == 0)
            break;
        if (now_ms() - t0 > 30000)
            die(1, "upgrade: volume transfer kvr to node %d (id %" PRIu32 ") failed: %s", to_i, to_id,
                cluster_strerror(rc));
        hold_ms(250);
    }
    for (int64_t w0 = now_ms(); now_ms() - w0 < 30000; hold_ms(100)) {
        check_unexpected_exits();
        struct rrec r;
        if (rep_rec_get(&r) == 0 && r.leader == to_i) {
            upg_transfers++;
            return;
        }
    }
    die(1, "upgrade: kvr leadership did not move to node %d within 30 s", to_i);
}

/* Transfers kvr leadership from_i -> to_i and back (between mixed versions) under continuous workload. */
static void upg_do_failover_and_back(int from_i, int to_i)
{
    ev("upgrade: mixed-version kvr failover/transfer node %d -> node %d -> node %d", from_i, to_i, from_i);
    upg_transfer_kvr(to_i);
    hold_ms(1000);
    upg_check_rules_all(0, 1);
    upg_transfer_kvr(from_i);
    hold_ms(1000);
    upg_check_rules_all(0, 1);
}

static void upg_run_upgrade_finish(int expect_fail)
{
    int peer = upg_pick_peer_except(-1);
    int pp = 0;
    node_snap(peer, NULL, NULL, &pp);
    char addr[64], out[4096] = "";
    snprintf(addr, sizeof addr, "127.0.0.1:%d", pp);
    char *argv[] = {upg_cli_bin, "cluster", "upgrade", "finish", addr, "--secret-file", secret_path, NULL};
    int rc = upg_run_cli(argv, out, sizeof out, 20000);
    if (expect_fail) {
        if (rc == 0)
            die(1, "upgrade finish unexpectedly succeeded while a node was rolled back to base");
        return;
    }
    if (rc != 0)
        die(1, "upgrade: tsdb cluster upgrade finish failed (rc=%d): %s", rc, out);
}

/* Starts the old base binary on finished node test_i's dirs: MUST exit 1 naming both levels without corrupting dirs,
 * then restarts cleanly on opt_upgrade_bin. */
static void upg_test_old_binary_refusal(int test_i)
{
    uint32_t test_nid = atomic_load(&nodes[test_i].id);
    int peer_i = upg_pick_peer_except(test_i);
    ev("upgrade: testing old base binary refusal on node %d (id %" PRIu32 ")", test_i, test_nid);
    upg_run_node_prepare(peer_i, test_nid, opt_upgrade_bin);
    upg_wait_prepared_ready(test_i, test_nid, 0, NULL);

    if (want_users)
        ju_fault(test_i);
    int wst = stop_node(test_i, SIGTERM);
    if (!(WIFEXITED(wst) && WEXITSTATUS(wst) == 0))
        die(1, "upgrade: node %d did not stop cleanly before old-binary check (status 0x%x)", test_i, wst);

    struct stat sb;
    off_t log_off = (stat(nodes[test_i].log, &sb) == 0) ? sb.st_size : 0;

    upg_set_node_bin(test_i, upg_base_bin[test_i]);

    char seen[PATH_MAX + 136];
    int64_t t_fork = 0;
    pid_t pid = spawn_node(test_i, NULL, seen, sizeof seen, &t_fork);
    int st = 0, exited = 0;
    for (int64_t t0 = now_ms(); now_ms() - t0 < 15000; usleep(20000)) {
        pid_t r = waitpid(pid, &st, WNOHANG);
        if (r == pid) {
            exited = 1;
            break;
        }
        if (r < 0) {
            if (errno == EINTR)
                continue;
            die(2, "upgrade: waitpid %d: %s", (int)pid, strerror(errno));
        }
    }
    if (!exited) {
        signal_child(pid, SIGKILL);
        while (waitpid(pid, NULL, 0) < 0 && errno == EINTR) {
        }
        unlink(seen);
        die(1, "upgrade: old base binary on node %d did not exit within 15 s after upgrade finish", test_i);
    }
    unlink(seen);
    if (!WIFEXITED(st) || WEXITSTATUS(st) != 1)
        die(1, "upgrade: old base binary on node %d exited status 0x%x (expected exit code 1)", test_i, st);

    /* Inspect newly appended stderr lines from nodes[test_i].log for both levels. */
    char tail[16384] = "";
    int lfd = open(nodes[test_i].log, O_RDONLY | O_CLOEXEC);
    if (lfd >= 0) {
        if (lseek(lfd, log_off, SEEK_SET) >= 0) {
            ssize_t nr = read(lfd, tail, sizeof tail - 1);
            if (nr > 0)
                tail[nr] = '\0';
        }
        close(lfd);
    }
    char want_base[32], want_new_v[32], want_new_r[32];
    snprintf(want_base, sizeof want_base, "level %" PRIu32, upg_base_level);
    snprintf(want_new_v, sizeof want_new_v, "version %" PRIu32, upg_target_level);
    snprintf(want_new_r, sizeof want_new_r, "runs %" PRIu32, upg_target_level);
    if (!strstr(tail, want_base) || (!strstr(tail, want_new_v) && !strstr(tail, want_new_r))) {
        die(1, "upgrade: old base binary stderr on node %d did not name both levels (%u, %u; got: %.400s)",
            test_i, upg_base_level, upg_target_level, tail);
    }

    /* Restart node test_i on opt_upgrade_bin and verify it rejoins cleanly with zero corruption. */
    upg_set_node_bin(test_i, opt_upgrade_bin);

    int sst = 0;
    if (start_node(test_i, NULL, &sst) != 0)
        die(1, "upgrade: node %d failed to restart on %s after old-binary refusal (status 0x%x, log %s)",
            test_i, opt_upgrade_bin, sst, nodes[test_i].log);
    restarts++;
    upg_wait_node_back(test_i, test_nid, upg_target_level, 0);
    upg_wait_rules_all(1, 15000);
    upg_refused_old_ok = 1;
}

static void nem_upgrade(void)
{
    if (upg_completed)
        return;

    upg_check_rules_all(0, 1);

    int upgraded[MAXN];
    memset(upgraded, 0, sizeof upgraded);
    int did_kill9_catchup = 0, did_kill9_drain = 0, did_failover = 0;
    int last_tier = -1;

    for (int step = 0; step < nn; step++) {
        int target_i = -1, tier = -1, picked = 0;
        for (int64_t p0 = now_ms(); now_ms() - p0 < 15000; hold_ms(200)) {
            check_unexpected_exits();
            if (upg_pick_next(upgraded, &target_i, &tier) == 0) {
                picked = 1;
                break;
            }
        }
        if (!picked)
            die(1, "upgrade: could not pick next node to upgrade at step %d", step);
        if (tier < last_tier)
            die(1, "upgrade: E38 order violated (tier %d after tier %d)", tier, last_tier);
        last_tier = tier;

        int kill9_catchup = (step == 1 && !did_kill9_catchup);
        int kill9_drain = (nn >= 5 && step == 2 && !did_kill9_drain && tier < 2);
        upg_upgrade_one(target_i, opt_upgrade_bin, 2u, 0, kill9_catchup, kill9_drain, &did_kill9_drain);
        upgraded[target_i] = 1;
        upg_nodes_upgraded++;
        if (kill9_catchup)
            did_kill9_catchup = 1;

        upg_check_rules_all(0, 1);

        if (!did_failover) {
            if (want_rep) {
                struct rrec rr;
                if (rep_rec_get(&rr) == 0 && rr.leader >= 0) {
                    int base_idx = -1, bump_idx = -1;
                    for (int r = 0; r < rr.nrep; r++) {
                        int ni = rr.node[r];
                        if (ni < 0)
                            continue;
                        if (upgraded[ni] && bump_idx < 0)
                            bump_idx = ni;
                        if (!upgraded[ni] && base_idx < 0)
                            base_idx = ni;
                    }
                    if (bump_idx >= 0 && base_idx >= 0) {
                        int other = upgraded[rr.leader] ? base_idx : bump_idx;
                        upg_do_failover_and_back(rr.leader, other);
                        did_failover = 1;
                    }
                }
            } else {
                /* Metadata-only run: failover Raft leader from a base voter to an upgraded voter. */
                int peer = upg_pick_peer_except(-1);
                struct view v;
                if (peer >= 0 && view_get(peer, &v, 2000) == 0) {
                    int rlead = idx_of_id(v.st.leader);
                    view_free(&v);
                    if (rlead >= 0 && !upgraded[rlead]) {
                        int has_bump = 0;
                        for (int j = 0; j < nn; j++)
                            has_bump |= upgraded[j];
                        if (has_bump) {
                            ev("upgrade: mixed-version Raft failover from base leader node %d", rlead);
                            int kst = stop_node(rlead, SIGKILL);
                            if (WIFSIGNALED(kst) && WTERMSIG(kst) == SIGKILL)
                                upg_kills++;
                            hold_ms(400);
                            restart_node(rlead);
                            settle("mixed-version Raft failover");
                            did_failover = 1;
                        }
                    }
                }
            }
        }
    }

    if (want_rep && !did_failover)
        die(1, "upgrade: did not exercise mixed-version kvr failover/transfer");
    if (!did_kill9_catchup)
        die(1, "upgrade: did not exercise kill -9 during catch-up");

    /* Pick a non-Raft-leader node for pre-finish rollback test. */
    int rb_i = -1;
    {
        int peer = upg_pick_peer_except(-1);
        struct view v;
        int rlead = -1;
        if (peer >= 0 && view_get(peer, &v, 2000) == 0) {
            rlead = idx_of_id(v.st.leader);
            view_free(&v);
        }
        rb_i = (rlead == 0) ? 1 : 0;
    }

    ev("upgrade: rolling back node %d to %s before upgrade finish", rb_i, upg_base_bin[rb_i]);
    upg_upgrade_one(rb_i, upg_base_bin[rb_i], 1u, 1, 0, 0, NULL);
    upg_rollbacks++;

    {
        struct upg_status_json st;
        char err[256] = "";
        if (upg_fetch_status(upg_pick_peer_except(-1), &st, err, sizeof err) != 0)
            die(1, "upgrade: status check after rollback failed: %s", err);
        if (!st.mixed_builds)
            die(1, "upgrade: expected mixed_builds=true while node %d is rolled back to base", rb_i);
    }
    upg_check_rules_all(0, 1);
    upg_run_upgrade_finish(1); /* must refuse while rb_i is on level 1 */
    hold_ms(1000);

    /* On long runs (> 120 s), keep exercising mixed-version faults up to halfway through --seconds. */
    int64_t half_ms = upg_t_start_ms + (int64_t)seconds * 500LL;
    while (seconds > 120 && now_ms() < half_ms && (half_ms - now_ms()) > 10000LL) {
        check_unexpected_exits();
        upg_check_rules_all(0, 1);
        switch ((unsigned)(rnd() % 3)) {
        case 0: nem_kill(); break;
        case 1: nem_partition(); break;
        default: nem_pause(); break;
        }
        settle("mixed-version fault");
        upg_check_rules_all(0, 1);
        hold_ms(rnd_range(300, 1200));
    }

    ev("upgrade: re-upgrading rolled-back node %d to %s", rb_i, opt_upgrade_bin);
    upg_upgrade_one(rb_i, opt_upgrade_bin, 2u, 0, 0, 0, NULL);
    upg_check_rules_all(0, 1);

    /* Commit upgrade finish, then confirm every UP server reports (rules & 1) != 0. */
    ev("upgrade: committing tsdb cluster upgrade finish");
    upg_run_upgrade_finish(0);
    upg_finished = 1;

    upg_wait_rules_all(1, 15000);

    /* Verify old base binary refuses to start on a finished cluster node and exits 1 naming both levels. */
    upg_test_old_binary_refusal(rb_i);

    atomic_store(&upg_completed, 1);
    effect_seen = 1;
}

static void upg_summary(void)
{
    if (!(nemeses & N_UPGRADE))
        return;
    printf("upgrade: completed=%d, nodes_upgraded=%u, kills=%u, transfers=%u, rollbacks=%u, "
           "rules_before_checks=%u, rules_after_checks=%u, old_bin_refused=%d\n",
           atomic_load(&upg_completed), upg_nodes_upgraded, upg_kills, upg_transfers, upg_rollbacks,
           upg_rules_before_checked, upg_rules_after_checked, upg_refused_old_ok);
}

#endif
