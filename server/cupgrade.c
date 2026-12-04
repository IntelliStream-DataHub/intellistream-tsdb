/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Rolling upgrade admin handlers & wire codecs (docs/design-cluster-data.md E37, E38, §14.1; P1).
 *
 * Handles:
 *   - CLUSTER_OP_UPGRADE_STATUS (28): cluster compat triple, cluster version, mixed-builds duration, prepared state,
 *     and per-member HBS_BUILD / heartbeat table.
 *   - CLUSTER_OP_UPGRADE_FINISH (29): on the Raft leader, verifies every non-OUT / non-DESTROYED member (other than
 *     DOWN members listed in --without) reported max_level >= target in HBS_BUILD from its current incarnation, then
 *     proposes & commits META_OP_CLUSTER_VERSION(target).
 *
 * Planted mutant (TSDB_CLUSTER_MUTANT under TSDB_TEST_HOOKS):
 *   - finishnocheck: skips the per-member HBS_BUILD level check in UPGRADE_FINISH (caught by test_cluster upgrade).
 */
#include "cupgrade.h"

#include <inttypes.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "cluster_int.h"
#include "compat_triple.h"
#include "cprepare.h"

#if defined(TSDB_TEST_LEVEL2) && !defined(TSDB_TEST_HOOKS)
#error "TSDB_TEST_LEVEL2 requires TSDB_TEST_HOOKS (never allowed in release builds)"
#endif

static int cupgrade_mutant(const char *name)
{
#ifdef TSDB_TEST_HOOKS
    const char *m = getenv("TSDB_CLUSTER_MUTANT");
    return m && !strcmp(m, name);
#else
    (void)name;
    return 0;
#endif
}

static void reply_text(uint64_t conn, uint32_t reqid, int32_t rc, const char *fmt, ...)
    __attribute__((format(printf, 4, 5)));
static void reply_text(uint64_t conn, uint32_t reqid, int32_t rc, const char *fmt, ...)
{
    char b[1024];
    va_list ap;
    va_start(ap, fmt);
    int l = vsnprintf(b, sizeof b, fmt, ap);
    va_end(ap);
    cl_admin_reply(conn, reqid, rc, b, l < 0 ? 0 : (size_t)l < sizeof b ? (size_t)l : sizeof b - 1);
}

static void put_le16(uint8_t *p, uint16_t v)
{
    p[0] = (uint8_t)v;
    p[1] = (uint8_t)(v >> 8);
}

static void put_le32(uint8_t *p, uint32_t v)
{
    p[0] = (uint8_t)v;
    p[1] = (uint8_t)(v >> 8);
    p[2] = (uint8_t)(v >> 16);
    p[3] = (uint8_t)(v >> 24);
}

static void put_le64(uint8_t *p, uint64_t v)
{
    for (int i = 0; i < 8; i++)
        p[i] = (uint8_t)(v >> (8 * i));
}

static uint16_t get_le16(const uint8_t *p) { return (uint16_t)p[0] | ((uint16_t)p[1] << 8); }

static uint32_t get_le32(const uint8_t *p)
{
    return (uint32_t)p[0] | ((uint32_t)p[1] << 8) | ((uint32_t)p[2] << 16) | ((uint32_t)p[3] << 24);
}

static uint64_t get_le64(const uint8_t *p)
{
    uint64_t v = 0;
    for (int i = 0; i < 8; i++)
        v |= (uint64_t)p[i] << (8 * i);
    return v;
}

/* ---- wire codecs ---- */

#define UPGRADE_STATUS_HDR_LEN 68u
#define UPGRADE_MEMBER_FIXED_LEN 38u

struct wbuf {
    uint8_t *p;
    size_t len, cap;
    int oom;
};

static uint8_t *wbuf_grow(struct wbuf *b, size_t n)
{
    if (b->oom)
        return NULL;
    if (b->len + n > b->cap) {
        size_t nc = b->cap ? b->cap * 2 : 512;
        while (nc < b->len + n)
            nc *= 2;
        uint8_t *np = realloc(b->p, nc);
        if (!np) {
            b->oom = 1;
            return NULL;
        }
        b->p = np;
        b->cap = nc;
    }
    uint8_t *at = b->p + b->len;
    b->len += n;
    return at;
}

int cupgrade_status_decode(const uint8_t *buf, size_t len, struct cluster_upgrade_status *out)
{
    if (!buf || !out || len < UPGRADE_STATUS_HDR_LEN)
        return -1;
    memset(out, 0, sizeof *out);
    if (buf[0] != CLUSTER_UPGRADE_STATUS_WIRE_VER)
        return -1;
    out->mixed = buf[1] ? 1u : 0u;
    out->prepared_ready = buf[2] ? 1u : 0u;
    out->prepared_unsafe = buf[3] ? 1u : 0u;
    out->cluster_triple[0] = get_le32(buf + 4);
    out->cluster_triple[1] = get_le32(buf + 8);
    out->cluster_triple[2] = get_le32(buf + 12);
    out->cluster_version = get_le32(buf + 16);
    out->self_level = get_le32(buf + 20);
    out->mixed_seconds = get_le64(buf + 24);
    out->prepared_node = get_le32(buf + 32);
    out->prepared_until_ms = get_le64(buf + 36);
    out->prepared_triple[0] = get_le32(buf + 44);
    out->prepared_triple[1] = get_le32(buf + 48);
    out->prepared_triple[2] = get_le32(buf + 52);
    out->wall_ms = get_le64(buf + 56);
    uint32_t nm = get_le32(buf + 64);
    size_t off = UPGRADE_STATUS_HDR_LEN;
    if (nm > (len - off) / UPGRADE_MEMBER_FIXED_LEN)
        return -1;
    if (nm > 0) {
        out->members = calloc(nm, sizeof *out->members);
        if (!out->members)
            return -1;
    }
    for (uint32_t i = 0; i < nm; i++) {
        if (len - off < UPGRADE_MEMBER_FIXED_LEN) {
            cupgrade_status_free(out);
            return -1;
        }
        struct cluster_upgrade_member *m = &out->members[i];
        const uint8_t *p = buf + off;
        m->id = get_le32(p + 0);
        m->state = p[4];
        m->have_build = p[5] ? 1u : 0u;
        m->prepared = p[6] ? 1u : 0u;
        m->triple[0] = get_le32(p + 8);
        m->triple[1] = get_le32(p + 12);
        m->triple[2] = get_le32(p + 16);
        m->max_level = get_le32(p + 20);
        m->rules_mask = get_le32(p + 24);
        m->hb_age_ms = get_le64(p + 28);
        uint16_t bl = get_le16(p + 36);
        off += UPGRADE_MEMBER_FIXED_LEN;
        if (bl > CLUSTER_BUILD_MAX || len - off < bl) {
            cupgrade_status_free(out);
            return -1;
        }
        if (bl) {
            if (!tsdb_compat_build_valid(buf + off, bl)) {
                cupgrade_status_free(out);
                return -1;
            }
            memcpy(m->build, buf + off, bl);
        }
        m->build[bl] = '\0';
        off += bl;
    }
    if (off != len) {
        cupgrade_status_free(out);
        return -1;
    }
    out->nmembers = nm;
    return 0;
}

void cupgrade_status_free(struct cluster_upgrade_status *st)
{
    if (!st)
        return;
    free(st->members);
    memset(st, 0, sizeof *st);
}

size_t cupgrade_finish_encode(const uint32_t *without, uint32_t nwithout, uint8_t *out, size_t cap)
{
    if (!out || nwithout > CLUSTER_UPGRADE_WITHOUT_MAX || (nwithout > 0 && !without))
        return 0;
    size_t need = 4u + (size_t)nwithout * 4u;
    if (cap < need)
        return 0;
    put_le32(out, nwithout);
    for (uint32_t i = 0; i < nwithout; i++)
        put_le32(out + 4u + (size_t)i * 4u, without[i]);
    return need;
}

int cupgrade_finish_decode(const uint8_t *p, size_t n, uint32_t *without, uint32_t cap, uint32_t *nwithout)
{
    if (!nwithout)
        return -1;
    if (n == 0) {
        *nwithout = 0;
        return 0;
    }
    if (!p || n < 4)
        return -1;
    uint32_t cnt = get_le32(p);
    if (cnt > CLUSTER_UPGRADE_WITHOUT_MAX || cnt > cap || n != 4u + (size_t)cnt * 4u)
        return -1;
    for (uint32_t i = 0; i < cnt; i++) {
        uint32_t id = get_le32(p + 4u + (size_t)i * 4u);
        if (id == 0)
            return -1;
        for (uint32_t j = 0; j < i; j++) {
            if (get_le32(p + 4u + (size_t)j * 4u) == id)
                return -1;
        }
        if (without)
            without[i] = id;
    }
    *nwithout = cnt;
    return 0;
}

/* ---- admin handlers (cluster thread only) ---- */

static int member_build_current(const struct meta_member *mb, struct cluster_build_info *bi)
{
    memset(bi, 0, sizeof *bi);
    if (cluster_member_build(mb->id, bi) && bi->incarnation >= mb->incarnation)
        return 1;
    uint32_t self_id = cl_self();
    if (self_id != 0 && mb->id == self_id) {
        cl_self_build_info(bi);
        return 1;
    }
    return 0;
}

static int triple_eq3(const uint32_t a[3], const uint32_t b[3])
{
    return a[0] == b[0] && a[1] == b[1] && a[2] == b[2];
}

void cupgrade_status_admin(uint64_t conn, uint32_t reqid, const uint8_t *body, size_t n)
{
    (void)body;
    if (n != 0) {
        reply_text(conn, reqid, META_ERR_INVALID, "upgrade status: expected empty body (got %zu bytes)", n);
        return;
    }
    const struct meta_state *sm = cl_view_meta();
    if (!sm || !sm->initialised) {
        reply_text(conn, reqid, CLUSTER_ERR_STATE, "upgrade status: cluster is not initialised");
        return;
    }
    uint32_t ctriple[3] = {0, 0, 0};
    meta_triple(sm, ctriple);
    uint32_t cver = meta_cluster_version(sm);
    uint32_t pnode = 0, ptriple[3] = {0, 0, 0};
    uint64_t puntil = 0;
    (void)meta_prepared(sm, &pnode, &puntil, ptriple);
    int mixed = cluster_builds_mixed();
    uint64_t mixed_s = mixed ? (uint64_t)cluster_builds_mixed_seconds() : 0;
    uint64_t now = cl_now_ns();
    uint64_t wms = cl_wall_ms();

    struct wbuf wb = {0};
    uint8_t *hdr = wbuf_grow(&wb, UPGRADE_STATUS_HDR_LEN);
    if (!hdr) {
        reply_text(conn, reqid, CLUSTER_ERR_RETRY, "upgrade status: out of memory");
        return;
    }
    memset(hdr, 0, UPGRADE_STATUS_HDR_LEN);
    hdr[0] = (uint8_t)CLUSTER_UPGRADE_STATUS_WIRE_VER;
    hdr[1] = mixed ? 1u : 0u;
    /* hdr[2] stays 1 only for READY: an older CLI reads it as a flag, so "drained but no longer safe" goes in hdr[3]. */
    int pst = pnode != 0 ? cprepare_ready_state(sm, cl_leader_id(), now, NULL, 0) : CPREP_NONE;
    hdr[2] = pst == CPREP_READY ? 1u : 0u;
    hdr[3] = pst == CPREP_UNSAFE ? 1u : 0u;
    put_le32(hdr + 4, ctriple[0]);
    put_le32(hdr + 8, ctriple[1]);
    put_le32(hdr + 12, ctriple[2]);
    put_le32(hdr + 16, cver);
    put_le32(hdr + 20, (uint32_t)META_LEVEL);
    put_le64(hdr + 24, mixed_s);
    put_le32(hdr + 32, pnode);
    put_le64(hdr + 36, puntil);
    put_le32(hdr + 44, ptriple[0]);
    put_le32(hdr + 48, ptriple[1]);
    put_le32(hdr + 52, ptriple[2]);
    put_le64(hdr + 56, wms);
    put_le32(hdr + 64, sm->nmembers);

    for (uint32_t i = 0; i < sm->nmembers; i++) {
        const struct meta_member *mb = &sm->members[i];
        struct cluster_build_info bi;
        int have = member_build_current(mb, &bi);
        uint64_t age_ms = cl_heard_age_ms(mb->id, now);
        size_t bl = have ? tsdb_compat_build_len(bi.build) : 0;
        uint8_t *p = wbuf_grow(&wb, UPGRADE_MEMBER_FIXED_LEN + bl);
        if (!p) {
            free(wb.p);
            reply_text(conn, reqid, CLUSTER_ERR_RETRY, "upgrade status: out of memory");
            return;
        }
        memset(p, 0, UPGRADE_MEMBER_FIXED_LEN);
        put_le32(p + 0, mb->id);
        p[4] = mb->state;
        p[5] = have ? 1u : 0u;
        p[6] = (pnode != 0 && pnode == mb->id) ? 1u : 0u;
        if (have) {
            put_le32(p + 8, bi.triple[0]);
            put_le32(p + 12, bi.triple[1]);
            put_le32(p + 16, bi.triple[2]);
            put_le32(p + 20, bi.max_level);
            put_le32(p + 24, bi.rules_mask);
        }
        put_le64(p + 28, age_ms);
        put_le16(p + 36, (uint16_t)bl);
        if (bl)
            memcpy(p + UPGRADE_MEMBER_FIXED_LEN, bi.build, bl);
    }

    cl_admin_reply(conn, reqid, 0, wb.p, wb.len);
    free(wb.p);
}

static int id_in_list(uint32_t id, const uint32_t *list, uint32_t n)
{
    for (uint32_t i = 0; i < n; i++)
        if (list[i] == id)
            return 1;
    return 0;
}

static void append_not_ready(char *buf, size_t cap, size_t *off, uint32_t id, uint32_t level, int have_inc,
                             uint8_t state)
{
    if (*off + 1 >= cap)
        return;
    const char *sep = *off ? ", " : "";
    int n;
    if (!have_inc) {
        n = snprintf(buf + *off, cap - *off, "%snode %" PRIu32 " (level 0, %s, no heartbeat)", sep, id,
                     meta_member_state_name(state));
    } else if (state == META_DOWN) {
        n = snprintf(buf + *off, cap - *off, "%snode %" PRIu32 " (level %" PRIu32 ", down)", sep, id, level);
    } else {
        n = snprintf(buf + *off, cap - *off, "%snode %" PRIu32 " (level %" PRIu32 ")", sep, id, level);
    }
    if (n > 0)
        *off += (size_t)n < cap - *off ? (size_t)n : cap - *off - 1;
}

static void append_triple_mismatch(char *buf, size_t cap, size_t *off, uint32_t id, const uint32_t got[3],
                                   const uint32_t want[3])
{
    if (*off + 1 >= cap)
        return;
    const char *sep = *off ? ", " : "";
    int n = snprintf(buf + *off, cap - *off,
                     "%snode %" PRIu32 " (compat %" PRIu32 " %" PRIu32 " %" PRIu32 " != cluster %" PRIu32 " %" PRIu32
                     " %" PRIu32 ")",
                     sep, id, got[0], got[1], got[2], want[0], want[1], want[2]);
    if (n > 0)
        *off += (size_t)n < cap - *off ? (size_t)n : cap - *off - 1;
}

void cupgrade_finish_admin(uint64_t conn, uint32_t reqid, const uint8_t *body, size_t n)
{
    uint32_t without[CLUSTER_UPGRADE_WITHOUT_MAX];
    uint32_t nwithout = 0;
    if (cupgrade_finish_decode(body, n, without, CLUSTER_UPGRADE_WITHOUT_MAX, &nwithout) != 0) {
        reply_text(conn, reqid, META_ERR_INVALID, "upgrade finish: malformed or duplicate --without body (%zu bytes)",
                   n);
        return;
    }
    const struct meta_state *sm = cl_meta();
    if (!sm || !sm->initialised) {
        reply_text(conn, reqid, CLUSTER_ERR_STATE, "upgrade finish: cluster is not initialised");
        return;
    }

    /* Validate every --without member: must exist and be DOWN. */
    for (uint32_t i = 0; i < nwithout; i++) {
        const struct meta_member *wm = meta_member(sm, without[i]);
        if (!wm) {
            reply_text(conn, reqid, META_ERR_NOTFOUND, "upgrade finish: --without node %" PRIu32 " is not a member",
                       without[i]);
            return;
        }
        if (wm->state != META_DOWN) {
            reply_text(conn, reqid, META_ERR_STATE,
                       "upgrade finish: --without node %" PRIu32 " is %s, not down (only DOWN members may be skipped)",
                       without[i], meta_member_state_name(wm->state));
            return;
        }
    }

    uint32_t ctriple[3] = {0, 0, 0};
    meta_triple(sm, ctriple);
    uint32_t cur = meta_cluster_version(sm);
    /* After a maintenance window (E39: a peer-protocol or in-place disk change) every member runs another triple than
     * the one INIT recorded; links refuse a mix, so members that all report this server's triple prove the window
     * happened. Unheard members refuse here: this is the one place that moves the record. */
    struct cluster_build_info self;
    cl_self_build_info(&self);
    int newtriple = !triple_eq3(self.triple, ctriple);
    if (newtriple && !cupgrade_mutant("finishnounheard")) {
        for (uint32_t i = 0; i < sm->nmembers; i++) {
            const struct meta_member *mb = &sm->members[i];
            struct cluster_build_info bi;
            if (mb->state >= META_OUT || id_in_list(mb->id, without, nwithout))
                continue;
            if (!member_build_current(mb, &bi) || !triple_eq3(bi.triple, self.triple)) {
                reply_text(conn, reqid, META_ERR_STATE,
                           "upgrade finish: node %" PRIu32 " has not reported compat %" PRIu32 " %" PRIu32 " %" PRIu32
                           " (the cluster records %" PRIu32 " %" PRIu32 " %" PRIu32 ")",
                           mb->id, self.triple[0], self.triple[1], self.triple[2], ctriple[0], ctriple[1], ctriple[2]);
                return;
            }
        }
    }
    if (newtriple)
        memcpy(ctriple, self.triple, sizeof ctriple);
    if (cur >= (uint32_t)META_LEVEL) {
        /* If another non-OUT/non-DESTROYED member already reports a higher level than this Raft leader, refuse
         * clearly instead of claiming nothing to do: the Raft leader itself must be upgraded first. */
        uint32_t highest = (uint32_t)META_LEVEL;
        for (uint32_t i = 0; i < sm->nmembers; i++) {
            const struct meta_member *mb = &sm->members[i];
            if (mb->state >= META_OUT || id_in_list(mb->id, without, nwithout))
                continue;
            struct cluster_build_info bi;
            if (member_build_current(mb, &bi) && bi.max_level > highest)
                highest = bi.max_level;
        }
        if (highest > cur) {
            uint32_t want = highest;
            char bad[768] = {0};
            size_t boff = 0;
            for (uint32_t i = 0; i < sm->nmembers; i++) {
                const struct meta_member *mb = &sm->members[i];
                if (mb->state >= META_OUT || id_in_list(mb->id, without, nwithout))
                    continue;
                struct cluster_build_info bi;
                int cur_inc = member_build_current(mb, &bi);
                uint32_t ml = cur_inc ? bi.max_level : 0;
                if (ml < want)
                    append_not_ready(bad, sizeof bad, &boff, mb->id, ml, cur_inc, mb->state);
                else if (cur_inc && !triple_eq3(bi.triple, ctriple))
                    append_triple_mismatch(bad, sizeof bad, &boff, mb->id, bi.triple, ctriple);
            }
            reply_text(conn, reqid, META_ERR_STATE,
                       "upgrade finish: cannot raise cluster version from %" PRIu32 " to %" PRIu32
                       " (Raft leader is at level %u); members not ready: %s",
                       cur, want, (unsigned)META_LEVEL, bad[0] ? bad : "Raft leader");
            return;
        }
        /* Even when META_LEVEL did not increase (e.g. patch release), refuse on triple mismatch or mixed UP builds. */
        char first_build[CLUSTER_BUILD_MAX + 1] = {0};
        for (uint32_t i = 0; i < sm->nmembers; i++) {
            const struct meta_member *mb = &sm->members[i];
            if (mb->state >= META_OUT || id_in_list(mb->id, without, nwithout))
                continue;
            struct cluster_build_info bi;
            if (!member_build_current(mb, &bi))
                continue;
            if (!triple_eq3(bi.triple, ctriple)) {
                reply_text(conn, reqid, META_ERR_STATE,
                           "upgrade finish: node %" PRIu32 " reports compat %" PRIu32 " %" PRIu32 " %" PRIu32
                           " (expected cluster compat %" PRIu32 " %" PRIu32 " %" PRIu32 ")",
                           mb->id, bi.triple[0], bi.triple[1], bi.triple[2], ctriple[0], ctriple[1], ctriple[2]);
                return;
            }
            if (mb->state != META_UP || !bi.build[0])
                continue;
            if (!first_build[0]) {
                snprintf(first_build, sizeof first_build, "%s", bi.build);
            } else if (strcmp(first_build, bi.build) != 0) {
                reply_text(conn, reqid, META_ERR_STATE,
                           "upgrade finish: cluster still runs mixed builds (%s vs %s); upgrade all UP members first",
                           first_build, bi.build);
                return;
            }
        }
        if (newtriple) {
            struct meta_entry te;
            meta_entry_init(&te);
            meta_op_compat(&te, ctriple);
            char tok[160];
            snprintf(tok, sizeof tok, "cluster compat recorded as %" PRIu32 " %" PRIu32 " %" PRIu32, ctriple[0],
                     ctriple[1], ctriple[2]);
            if (cl_propose_reply(&te, conn, reqid, 0, tok) == 0)
                cl_say("cluster compat record proposed: %" PRIu32 " %" PRIu32 " %" PRIu32, ctriple[0], ctriple[1],
                       ctriple[2]);
            return;
        }
        reply_text(conn, reqid, META_OK, "cluster version is already %" PRIu32 " (max level %u): nothing to do", cur,
                   (unsigned)META_LEVEL);
        return;
    }

    uint32_t target = (uint32_t)META_LEVEL;

    if (!cupgrade_mutant("finishnocheck")) {
        char bad[768] = {0};
        size_t boff = 0;
        uint32_t nbad = 0;
        for (uint32_t i = 0; i < sm->nmembers; i++) {
            const struct meta_member *mb = &sm->members[i];
            if (mb->state >= META_OUT)
                continue;
            if (id_in_list(mb->id, without, nwithout))
                continue;
            struct cluster_build_info bi;
            int cur_inc = member_build_current(mb, &bi);
            uint32_t ml = cur_inc ? bi.max_level : 0;
            if (!cur_inc || ml < target) {
                append_not_ready(bad, sizeof bad, &boff, mb->id, ml, cur_inc, mb->state);
                nbad++;
            } else if (!triple_eq3(bi.triple, ctriple)) {
                append_triple_mismatch(bad, sizeof bad, &boff, mb->id, bi.triple, ctriple);
                nbad++;
            }
        }
        if (nbad > 0) {
            reply_text(conn, reqid, META_ERR_STATE,
                       "upgrade finish: cannot raise cluster version from %" PRIu32 " to %" PRIu32
                       "; members not ready: %s",
                       cur, target, bad);
            return;
        }
    }

    struct meta_entry e;
    meta_entry_init(&e);
    /* The reply carries the first op's result: the version raise, which can be refused; the record of the triple cannot
     * fail here (checked above, and a concurrent finish only makes it STALE). */
    meta_op_cluster_version(&e, target);
    if (newtriple && !cupgrade_mutant("finishnocompat"))
        meta_op_compat(&e, ctriple);
    char ok[160];
    snprintf(ok, sizeof ok, "cluster version raised from %" PRIu32 " to %" PRIu32, cur, target);
    if (cl_propose_reply(&e, conn, reqid, 0, ok) == 0)
        cl_say("cluster version raise proposed: %" PRIu32 " -> %" PRIu32, cur, target);
}
