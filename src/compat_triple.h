/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Compatibility triple (docs/design-cluster-data.md E37, E41, §14.1):
 *   - TSDB_COMPAT_DISK: on-disk format version (FORMAT_VERSION, src/internal.h)
 *   - TSDB_COMPAT_META: metadata snapshot version (META_SNAP_VERSION, server/meta.h)
 *   - TSDB_COMPAT_PEER: cluster peer protocol version (PL_CL_VERSION, server/peerlink.h; covers client protocol too)
 *
 * Rolling upgrades work only between builds with an identical triple; any difference is refused at HELLO with both
 * triples logged, and every heartbeat reports the triple, max_level and build id via HBS_BUILD (section 13).
 */
#ifndef TSDB_COMPAT_TRIPLE_H
#define TSDB_COMPAT_TRIPLE_H

#include <inttypes.h>
#include <stddef.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "../server/meta.h"
#include "../server/peerlink.h"

#ifdef FORMAT_VERSION
#ifdef TSDB_FORMAT_VERSION
_Static_assert(FORMAT_VERSION == TSDB_FORMAT_VERSION, "FORMAT_VERSION and TSDB_FORMAT_VERSION disagree");
#endif
#define TSDB_COMPAT_DISK ((uint32_t)FORMAT_VERSION)
#elif defined(TSDB_FORMAT_VERSION)
#define TSDB_COMPAT_DISK ((uint32_t)TSDB_FORMAT_VERSION)
#else
#error "compat_triple.h requires FORMAT_VERSION (src/internal.h) or -DTSDB_FORMAT_VERSION"
#endif

#define TSDB_COMPAT_META  ((uint32_t)META_SNAP_VERSION)
#define TSDB_COMPAT_PEER  ((uint32_t)PL_CL_VERSION)
#define TSDB_COMPAT_LEVEL ((uint32_t)META_LEVEL)

/* Maximum length (bytes, excluding NUL) of a build identifier carried in HELLO and HBS_BUILD. */
#define TSDB_COMPAT_BUILD_MAX 128

struct tsdb_compat_triple {
    uint32_t disk;
    uint32_t meta;
    uint32_t peer;
};

static inline struct tsdb_compat_triple tsdb_compat_self(void)
{
    struct tsdb_compat_triple t = {TSDB_COMPAT_DISK, TSDB_COMPAT_META, TSDB_COMPAT_PEER};
    return t;
}

static inline int tsdb_compat_equal(const struct tsdb_compat_triple *a, const struct tsdb_compat_triple *b)
{
    return a && b && a->disk == b->disk && a->meta == b->meta && a->peer == b->peer;
}

static inline size_t tsdb_compat_build_len(const char *build_str)
{
    if (!build_str)
        return 0;
    size_t n = strlen(build_str);
    return n > TSDB_COMPAT_BUILD_MAX ? TSDB_COMPAT_BUILD_MAX : n;
}

/* Printable non-whitespace ASCII only (0x21..0x7e): prevents log/terminal control injection in pre-AUTH wire strings. */
static inline int tsdb_compat_build_valid(const uint8_t *p, size_t n)
{
    if (n > TSDB_COMPAT_BUILD_MAX || (n > 0 && !p))
        return 0;
    for (size_t i = 0; i < n; i++)
        if (p[i] < 0x21u || p[i] > 0x7eu)
            return 0;
    return 1;
}

/* Copy an untrusted string for logging, replacing non-printable ASCII (< 0x20 or >= 0x7f) with '?'. */
static inline void tsdb_compat_sanitize_log(const char *src, char *dst, size_t cap)
{
    if (!dst || cap == 0)
        return;
    if (!src || !src[0]) {
        snprintf(dst, cap, "?");
        return;
    }
    size_t i = 0;
    for (; i + 1 < cap && src[i]; i++) {
        unsigned char c = (unsigned char)src[i];
        dst[i] = (c >= 0x20u && c <= 0x7eu) ? (char)c : '?';
    }
    dst[i] = '\0';
}

/* Format "compat F S P level L build B" into buf[0..sz). Returns snprintf count, or -1 on bad args. */
static inline int tsdb_compat_format(char *buf, size_t sz, const char *build_str)
{
    if (!buf || sz == 0)
        return -1;
    const char *b = (build_str && build_str[0]) ? build_str : "dev";
    return snprintf(buf, sz, "compat %" PRIu32 " %" PRIu32 " %" PRIu32 " level %" PRIu32 " build %.*s",
                    TSDB_COMPAT_DISK, TSDB_COMPAT_META, TSDB_COMPAT_PEER, TSDB_COMPAT_LEVEL,
                    TSDB_COMPAT_BUILD_MAX, b);
}

static inline int tsdb_compat_parse_u32(const char **pp, uint32_t *out)
{
    const char *p = *pp;
    if (!p || *p < '0' || *p > '9')
        return -1;
    uint64_t v = 0;
    while (*p >= '0' && *p <= '9') {
        v = v * 10u + (uint64_t)(*p - '0');
        if (v > UINT32_MAX)
            return -1;
        p++;
    }
    if (v == 0)
        return -1;
    *pp = p;
    *out = (uint32_t)v;
    return 0;
}

/* Parse "compat F S P level L build B" (strict single spaces, positive u32s, printable non-whitespace build; trailing
 * CR/LF ignored). Returns 0 on success, -1 on malformed input. */
static inline int tsdb_compat_parse(const char *line, struct tsdb_compat_triple *triple, uint32_t *level,
                                    char *build, size_t build_sz)
{
    if (!line || strncmp(line, "compat ", 7) != 0)
        return -1;
    const char *p = line + 7;
    uint32_t f = 0, s = 0, pr = 0, lvl = 0;
    if (tsdb_compat_parse_u32(&p, &f) != 0 || *p != ' ')
        return -1;
    p++;
    if (tsdb_compat_parse_u32(&p, &s) != 0 || *p != ' ')
        return -1;
    p++;
    if (tsdb_compat_parse_u32(&p, &pr) != 0 || strncmp(p, " level ", 7) != 0)
        return -1;
    p += 7;
    if (tsdb_compat_parse_u32(&p, &lvl) != 0 || strncmp(p, " build ", 7) != 0)
        return -1;
    p += 7;
    size_t bl = strlen(p);
    while (bl > 0 && (p[bl - 1] == '\n' || p[bl - 1] == '\r'))
        bl--;
    if (bl == 0 || bl > TSDB_COMPAT_BUILD_MAX || !tsdb_compat_build_valid((const uint8_t *)p, bl))
        return -1;
    if (triple) {
        triple->disk = f;
        triple->meta = s;
        triple->peer = pr;
    }
    if (level)
        *level = lvl;
    if (build && build_sz > 0) {
        size_t copy = bl < build_sz - 1 ? bl : build_sz - 1;
        memcpy(build, p, copy);
        build[copy] = '\0';
    }
    return 0;
}

#endif /* TSDB_COMPAT_TRIPLE_H */
