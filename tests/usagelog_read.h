/* SPDX-License-Identifier: AGPL-3.0-only */
/* Reading a usage log (docs/usage-log.md) in C tests: the files' lines, and sums over them. */
#ifndef TSDB_TEST_USAGELOG_READ_H
#define TSDB_TEST_USAGELOG_READ_H

#include <dirent.h>
#include <limits.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

struct ulog {
    char **line;
    size_t n, cap;
    size_t torn; /* files that do not end with a newline, and lines that do not end with a brace */
};

static inline int ulog_name_cmp(const void *a, const void *b) { return strcmp(*(char *const *)a, *(char *const *)b); }

/* Adds every line of dir/usage-*.jsonl, in the order of the files. */
static inline void ulog_read(struct ulog *u, const char *dir)
{
    char *f[64];
    size_t nf = 0;
    DIR *d = opendir(dir);
    for (struct dirent *e; d && (e = readdir(d)) && nf < 64;)
        if (strncmp(e->d_name, "usage-", 6) == 0)
            f[nf++] = strdup(e->d_name);
    if (d)
        closedir(d);
    qsort(f, nf, sizeof f[0], ulog_name_cmp);
    for (size_t i = 0; i < nf; i++) {
        char p[PATH_MAX + 300];
        snprintf(p, sizeof p, "%s/%s", dir, f[i]);
        free(f[i]);
        FILE *h = fopen(p, "r");
        char *l = NULL;
        size_t c = 0;
        for (ssize_t k; h && (k = getline(&l, &c, h)) > 0;) {
            if (k < 3 || l[k - 1] != '\n' || l[k - 2] != '}' || l[0] != '{')
                u->torn++;
            if (u->n == u->cap)
                u->line = realloc(u->line, (u->cap = u->cap ? u->cap * 2 : 256) * sizeof *u->line);
            u->line[u->n++] = strdup(l);
        }
        free(l);
        if (h)
            fclose(h);
    }
}

static inline void ulog_free(struct ulog *u)
{
    for (size_t i = 0; i < u->n; i++)
        free(u->line[i]);
    free(u->line);
    memset(u, 0, sizeof *u);
}

/* The text after "key": (a path "storage.rows" looks inside the object), NULL without it. The test's names hold no
 * quoted key. */
static inline const char *ulog_at(const char *line, const char *path)
{
    char k[64];
    const char *dot = strchr(path, '.');
    if (dot) {
        snprintf(k, sizeof k, "\"%.*s\":{", (int)(dot - path), path);
        const char *o = strstr(line, k), *end = o ? strchr(o, '}') : NULL;
        snprintf(k, sizeof k, "\"%s\":", dot + 1);
        const char *v = o ? strstr(o + 1, k) : NULL;
        return v && v < end ? v + strlen(k) : NULL;
    }
    snprintf(k, sizeof k, "\"%s\":", path);
    const char *v = strstr(line, k);
    return v ? v + strlen(k) : NULL;
}

static inline long long ulog_num(const char *line, const char *path)
{
    const char *v = ulog_at(line, path);
    return v ? strtoll(v, NULL, 10) : 0;
}

static inline bool ulog_is(const char *line, const char *path, const char *text)
{
    const char *v = ulog_at(line, path);
    char t[300];
    snprintf(t, sizeof t, "\"%s\"", text);
    return v && strncmp(v, t, strlen(t)) == 0;
}

/* The lines of a kind ("interval", "event"), a tenant and an op (NULL: any). */
static inline bool ulog_match(const char *line, const char *kind, const char *tenant, const char *op)
{
    return ulog_is(line, "kind", kind) && (!tenant || ulog_is(line, "tenant", tenant)) && (!op || ulog_is(line, "op", op));
}

static inline long long ulog_sum(const struct ulog *u, const char *kind, const char *tenant, const char *op,
                                 const char *path)
{
    long long s = 0;
    for (size_t i = 0; i < u->n; i++)
        if (ulog_match(u->line[i], kind, tenant, op))
            s += path ? ulog_num(u->line[i], path) : 1;
    return s;
}

static inline const char *ulog_last(const struct ulog *u, const char *kind, const char *tenant, const char *op)
{
    const char *l = NULL;
    for (size_t i = 0; i < u->n; i++)
        if (ulog_match(u->line[i], kind, tenant, op))
            l = u->line[i];
    return l;
}

/* Every line of dir is JSON in UTF-8, and no (boot, kind, tenant) repeats a seq. 0, or the checker's exit status. */
static inline int ulog_check_json(const char *dir)
{
    char cmd[PATH_MAX * 4 + 1200];
    snprintf(cmd, sizeof cmd,
             "python3 - '%s' <<'PY'\n"
             "import glob, json, sys\n"
             "seen = set()\n"
             "for f in glob.glob(sys.argv[1] + '/usage-*.jsonl'):\n"
             "    for l in open(f, 'rb').read().decode('utf-8', 'strict').split('\\n')[:-1]:\n"
             "        r = json.loads(l, object_pairs_hook=lambda p: dict(p) if len(dict(p)) == len(p) else 1 / 0)\n"
             "        k = (r['boot_id'], r['kind'], r.get('tenant_hex', r['tenant']) if r['kind'] == 'interval' else '', r['seq'])\n"
             "        assert k not in seen, k\n"
             "        seen.add(k)\n"
             "        assert r['schema'] == 1 and r['cluster_id'] and len(r['boot_id']) == 16\n"
             "        assert r['kind'] == 'event' or r['period_end_ms'] >= r['period_start_ms']\n"
             "PY",
             dir);
    return system(cmd);
}

#endif
