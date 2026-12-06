/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * The metadata snapshot decoder (server/meta.c meta_snapshot_decode) on arbitrary bytes. A snapshot comes from a peer,
 * from the state directory and from a backup target (restore, tools/bkexport.c), which may be damaged: the decoder
 * must not read past the length it is given, and whatever it accepts must be a state the rest of the code can use: it
 * encodes, decodes again to the same state (meta_hash), copies, and its volumes' margins are computed without
 * overflow (UBSan). A refused input leaves the state it was decoded into as it was. A second pass fixes magic,
 * version and the CRC so that every structure check behind them is reached.
 */
#include "fuzz.h"
#include "meta.h"

uint32_t iso_crc32c(uint32_t crc, const void *buf, size_t len);

int LLVMFuzzerInitialize(int *argc, char ***argv)
{
    (void)argc, (void)argv;
    return 0;
}

static void check(const uint8_t *p, size_t n)
{
    struct meta_state m;
    meta_init(&m);
    uint64_t h0 = meta_hash(&m);
    int rc = meta_snapshot_decode(&m, p, n);
    if (rc != META_OK) {
        if ((rc != META_ERR_FORMAT && rc != META_ERR_LEVEL) || meta_hash(&m) != h0)
            abort();
        meta_free(&m);
        return;
    }
    uint64_t h = meta_hash(&m);
    uint8_t *img = NULL;
    size_t len = 0;
    if (meta_snapshot_encode(&m, &img, &len) != META_OK)
        abort();
    struct meta_state back;
    meta_init(&back);
    if (meta_snapshot_decode(&back, img, len) != META_OK || meta_hash(&back) != h)
        abort();
    struct meta_state cp; /* meta_copy fills a state that holds nothing */
    meta_copy(&cp, &back);
    if (meta_hash(&cp) != h)
        abort();
    for (uint32_t i = 0; i < cp.nvolumes; i++) {
        int young = 0, settled = 0;
        meta_vol_margins(&cp, &cp.volumes[i], NULL, &young, &settled);
    }
    meta_free(&cp);
    meta_free(&back);
    meta_free(&m);
    free(img);
}

int LLVMFuzzerTestOneInput(const uint8_t *data, size_t size)
{
    /* an exact-size copy: a read past the end is the sanitizer's to find */
    uint8_t *p = malloc(size ? size : 1);
    if (!p)
        return 0;
    if (size)
        memcpy(p, data, size);
    else
        p[0] = 0;
    check(p, size);
    if (size >= 28) {
        /* the second pass: the snapshot's magic and version from a valid one (encoded once), the CRC over the rest */
        static uint8_t hdr[8];
        static int have_hdr;
        if (!have_hdr) {
            uint8_t *img = NULL;
            size_t len = 0;
            struct meta_state e;
            meta_init(&e);
            if (meta_snapshot_encode(&e, &img, &len) != META_OK || len < 8)
                abort();
            memcpy(hdr, img, 8);
            free(img);
            meta_free(&e);
            have_hdr = 1;
        }
        memcpy(p, hdr, 8);
        uint32_t crc = iso_crc32c(0, p, size - 4);
        memcpy(p + size - 4, &crc, 4);
        check(p, size);
    }
    free(p);
    return 0;
}

/* ---------------------------------------------------------------- seeds: a few small valid states */

static int apply1(struct meta_state *m, struct meta_entry *e)
{
    int res[16];
    uint32_t nops = e->nops; /* every op of the entry must apply, or a seed silently lacks what it was to hold */
    if (nops < 1 || nops > 16)
        return -1;
    meta_entry_finish(e);
    int rc = meta_apply(m, m->applied + 1, 1, e->buf, e->len, res, 16);
    meta_entry_free(e);
    meta_entry_init(e);
    if (rc != META_OK)
        return -1;
    for (uint32_t i = 0; i < nops; i++)
        if (res[i] != META_OK)
            return -1;
    return 0;
}

static void member(struct meta_member *mb, uint32_t id)
{
    memset(mb, 0, sizeof *mb);
    mb->id = id;
    snprintf(mb->addr, sizeof mb->addr, "10.0.0.%u:5555", id);
    snprintf(mb->peer, sizeof mb->peer, "10.0.0.%u:5556", id);
    snprintf(mb->rack, sizeof mb->rack, "r%u", id % 3);
    mb->flags = META_MF_ALL;
}

static void vol(struct meta_entry *e, uint32_t number, int kind, uint8_t red, uint8_t k, uint8_t mm, uint32_t n,
                uint32_t min_isr)
{
    struct meta_volume_add a;
    memset(&a, 0, sizeof a);
    a.number = number;
    snprintf(a.name, sizeof a.name, "v%u", number);
    a.uuid[0] = (uint8_t)(number + 1);
    a.kind = (uint8_t)kind;
    a.min_isr = min_isr;
    a.n = n;
    for (uint32_t i = 0; i < n; i++) {
        a.nodes[i] = i + 1;
        a.rid[i] = kind == META_VOL_SHARED ? 0 : 1000 + number * 10 + i;
    }
    if (kind == META_VOL_SHARED) {
        snprintf(a.st.path, sizeof a.st.path, "/mnt/v%u", number);
        snprintf(a.st.export, sizeof a.st.export, "nfs:/pool/v%u", number);
        snprintf(a.st.fstype, sizeof a.st.fstype, "nfs4");
    }
    a.redundancy = red;
    a.ec_k = k;
    a.ec_m = mm;
    if (red == META_RED_EC) {
        a.nstripe = (uint32_t)k + mm;
        for (uint32_t i = 0; i < a.nstripe; i++)
            a.stripe[i] = i + 1;
    }
    meta_op_volume_add(e, &a);
}

static void put_state(const char *dir, const char *name, const struct meta_state *m)
{
    uint8_t *img = NULL;
    size_t len = 0;
    if (meta_snapshot_encode(m, &img, &len) != META_OK) {
        fprintf(stderr, "fuzz_metasnap: cannot encode seed %s\n", name);
        exit(1);
    }
    fuzz_put(dir, name, img, len);
    free(img);
}

static void cluster(struct meta_state *m, struct meta_entry *e, int mode, uint32_t nmembers)
{
    struct meta_settings s;
    struct meta_member mb;
    uint8_t uuid[16] = {1, 2, 3};
    meta_settings_default(&s);
    member(&mb, 1);
    meta_op_init(e, uuid, &s, &mb, mode, META_LEVEL);
    for (uint32_t id = 2; id <= nmembers; id++) {
        member(&mb, id);
        meta_op_member_add(e, &mb);
    }
    if (apply1(m, e) != 0) {
        fprintf(stderr, "fuzz_metasnap: cannot build a seed cluster\n");
        exit(1);
    }
}

void fuzz_seeds(const char *dir)
{
    struct meta_state m;
    struct meta_entry e;
    meta_entry_init(&e);

    meta_init(&m);
    put_state(dir, "seed-empty", &m);

    cluster(&m, &e, META_MODE_REPLICATED, 7);
    put_state(dir, "seed-members", &m);
    vol(&e, 1, META_VOL_REPLICATED, META_RED_REPLICAS, 0, 0, 3, 2);
    vol(&e, 2, META_VOL_REPLICATED, META_RED_EC, 4, 2, 3, 2);
    meta_op_user_put(&e, "alice", 0, "\0\0\0\0alice", 9);
    if (apply1(&m, &e) != 0)
        exit(1);
    put_state(dir, "seed-volumes", &m);
    /* a conversion in flight: 4+2 -> 2+1 */
    struct meta_redundancy_target t = {.redundancy = META_RED_EC, .ec_k = 2, .ec_m = 1, .replicas = 2};
    meta_op_volume_redundancy(&e, 2, &t, meta_volume(&m, 2)->epoch);
    if (apply1(&m, &e) != 0)
        exit(1);
    put_state(dir, "seed-conversion", &m);
    meta_free(&m);

    meta_init(&m);
    cluster(&m, &e, META_MODE_SHARED, 3);
    vol(&e, 1, META_VOL_SHARED, META_RED_REPLICAS, 0, 0, 2, 1);
    if (apply1(&m, &e) != 0)
        exit(1);
    put_state(dir, "seed-shared", &m);
    meta_free(&m);
    meta_entry_free(&e);
}
