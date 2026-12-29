/* SPDX-License-Identifier: AGPL-3.0-only */
/* Command line client for a tsdb directory. */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "cfg.h"
#include "common.h"
#include "dump.h"
#include "tsdb.h"
#include "../client/tsdb_client.h"
#include "../src/chunk.h"
#include "../src/chunkstore_raw.h"
#include "../src/disk.h"
#include "../src/ecdiverge.h"
#include "../src/ecunsettle.h"
#include "../src/tierctl.h"
#include "../src/tiersalv.h"
#include "../src/tierscrub.h"
#include "../src/tiers.h"
#include "../src/compat_triple.h"
#include "tsdb_calendar.h"

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <grp.h>
#include <limits.h>
#include <math.h>
#include <pwd.h>
#include <sys/stat.h>
#include <sys/statvfs.h>
#include <unistd.h>

#ifndef TSDB_BUILD_VERSION
#define TSDB_BUILD_VERSION "dev"
#endif

static void drop_root(const char *dir);

/* Forward declaration: defined below after helpers; drops root once across all disk paths before mutating any disk. */
static void drop_root_multi(const char *const *paths, int npaths);

static void fmt_disk_size(uint64_t b, char *buf, size_t cap)
{
    if (b == 0) {
        snprintf(buf, cap, "0");
        return;
    }
    if (b < 1000) {
        snprintf(buf, cap, "%" PRIu64 "B", b);
        return;
    }
    static const char *const units[] = {"B", "KB", "MB", "GB", "TB", "PB"};
    double v = (double)b;
    int u = 0;
    while (v >= 1000.0 && u < 5) {
        v /= 1000.0;
        u++;
    }
    if (v >= 100.0)
        snprintf(buf, cap, "%.0f%s", v, units[u]);
    else if (v >= 10.0)
        snprintf(buf, cap, "%.1f%s", v, units[u]);
    else
        snprintf(buf, cap, "%.2f%s", v, units[u]);
}

static int disk_parse_spec(const char *arg, char *pathbuf, size_t cap, int *cls_out)
{
    int cls = DISK_CLASS_NONE;
    const char *slash = strrchr(arg, '/');
    const char *colon = strrchr(slash ? slash + 1 : arg, ':');
    if (colon) {
        size_t plen = (size_t)(colon - arg);
        if (plen == 0 || plen >= cap) {
            fprintf(stderr, "tsdb disk init: invalid path '%s'\n", arg);
            return -1;
        }
        cls = disk_class_parse(colon + 1);
        if (cls == DISK_CLASS_NONE) {
            fprintf(stderr, "tsdb disk init: unknown class '%s' (expected nvme, ssd or hdd)\n", colon + 1);
            return -1;
        }
        memcpy(pathbuf, arg, plen);
        pathbuf[plen] = '\0';
    } else {
        if (!*arg || strlen(arg) >= cap) {
            fprintf(stderr, "tsdb disk init: invalid path '%s'\n", arg);
            return -1;
        }
        snprintf(pathbuf, cap, "%s", arg);
    }
    *cls_out = cls;
    return 0;
}

/* `tsdb disk init|show|list` (docs/design-cluster-data.md §15.1, D11). */
static int disk_cli(int argc, char **argv)
{
    if (argc < 2) {
        fprintf(stderr, "usage: tsdb disk init [--chunks] [--raw] [--force] PATH[:CLASS]...\n"
                        "       tsdb disk show PATH...\n"
                        "       tsdb disk list [-H] PATH...\n");
        return 2;
    }
    if (strcmp(argv[1], "init") == 0) {
        const char *specs[256];
        int nspecs = 0;
        bool want_chunks = false;
        bool want_raw = false;
        bool force = false;
        for (int i = 2; i < argc; i++) {
            if (strcmp(argv[i], "--chunks") == 0) {
                want_chunks = true;
            } else if (strcmp(argv[i], "--raw") == 0) {
                want_raw = true;
            } else if (strcmp(argv[i], "--force") == 0) {
                force = true;
            } else if (argv[i][0] != '-') {
                if (nspecs >= (int)(sizeof specs / sizeof specs[0])) {
                    fprintf(stderr, "tsdb disk init: too many disks (max %zu)\n", sizeof specs / sizeof specs[0]);
                    return 2;
                }
                specs[nspecs++] = argv[i];
            } else {
                fprintf(stderr, "usage: tsdb disk init [--chunks] [--raw] [--force] PATH[:CLASS]...\n");
                return 2;
            }
        }
        if (nspecs == 0) {
            fprintf(stderr, "usage: tsdb disk init [--chunks] [--raw] [--force] PATH[:CLASS]...\n");
            return 2;
        }
        /* Validate all PATH[:CLASS] specs and resolve privilege drop before touching any disk. */
        static char parsed_paths[256][PATH_MAX];
        const char *path_ptrs[256];
        int parsed_cls[256];
        for (int s = 0; s < nspecs; s++) {
            if (disk_parse_spec(specs[s], parsed_paths[s], sizeof parsed_paths[s], &parsed_cls[s]) != 0)
                return 2;
            path_ptrs[s] = parsed_paths[s];
        }
        drop_root_multi(path_ptrs, nspecs);
        for (int s = 0; s < nspecs; s++) {
            const char *pathbuf = parsed_paths[s];
            int cls = parsed_cls[s];
            disk_meta d;
            char why[512];
            bool is_raw = want_raw || chunk_raw_is_blkdev(pathbuf);
            int rc = is_raw ? disk_init_raw(pathbuf, cls, NULL, force, &d, why, sizeof why)
                            : disk_init2(pathbuf, cls, NULL, want_chunks, &d, why, sizeof why);
            if (rc != 0) {
                fprintf(stderr, "tsdb disk init: %s\n", why[0] ? why : tsdb_strerror(rc));
                return 1;
            }
            char hex[33];
            chunk_oid_hex(d.store_id, hex);
            if (is_raw) {
                chunk_raw_probe_info pi;
                memset(&pi, 0, sizeof pi);
                (void)chunk_raw_probe(pathbuf, &pi, NULL, 0);
                const char *zname = pi.zoned_model == 2 ? ", zoned host-managed"
                                    : pi.zoned_model == 1 ? ", zoned host-aware" : "";
                printf("disk %s: raw, id %s, class %s, size %" PRIu64 " B, block %u B%s\n",
                       pathbuf, hex, disk_class_name(d.disk_class), pi.device_size, pi.block_size, zname);
            } else {
                printf("disk %s: id %s, class %s, sync_p50 %" PRIu64 " us\n",
                       pathbuf, hex, disk_class_name(d.disk_class), d.sync_p50_us);
            }
        }
        return 0;
    }
    if (strcmp(argv[1], "show") == 0) {
        if (argc < 3) {
            fprintf(stderr, "usage: tsdb disk show PATH...\n");
            return 2;
        }
        const char *paths[256];
        int npaths = 0;
        for (int i = 2; i < argc; i++) {
            if (!argv[i][0] || argv[i][0] == '-') {
                fprintf(stderr, "usage: tsdb disk show PATH...\n");
                return 2;
            }
            if (npaths >= (int)(sizeof paths / sizeof paths[0])) {
                fprintf(stderr, "tsdb disk show: too many disks (max %zu)\n", sizeof paths / sizeof paths[0]);
                return 2;
            }
            paths[npaths++] = argv[i];
        }
        drop_root_multi(paths, npaths);
        int had_err = 0;
        for (int i = 0; i < npaths; i++) {
            const char *path = paths[i];
            disk_meta d;
            int rc = disk_load(path, &d);
            if (rc != 0) {
                if (rc == TSDB_ERR_NOTFOUND)
                    fprintf(stderr, "tsdb disk show: %s: no %s metadata file\n", path, DISK_META_FILE);
                else if (rc != TSDB_ERR_CORRUPT || chunk_raw_is_path(path)) /* a corrupt directory's DISK is logged by
                                                                              * disk_load; a raw device's records may not be */
                    fprintf(stderr, "tsdb disk show: %s: %s\n", path, tsdb_strerror(rc));
                had_err = 1;
                continue;
            }
            if (i > 0)
                putchar('\n');
            char shex[33], chex[33];
            chunk_oid_hex(d.store_id, shex);
            printf("path: %s\n", path);
            printf("version: %" PRIu32 "\n", d.version);
            printf("store_id: %s\n", shex);
            printf("class: %s\n", disk_class_name(d.disk_class));
            if (chunk_raw_is_path(path)) {
                chunk_raw_probe_info pi;
                memset(&pi, 0, sizeof pi);
                (void)chunk_raw_probe(path, &pi, NULL, 0);
                printf("mode: raw\n");
                printf("size_bytes: %" PRIu64 "\n", pi.device_size);
                printf("block_size: %" PRIu32 "\n", pi.block_size);
                printf("zoned: %s\n", pi.zoned_model == 2 ? "host-managed"
                                      : pi.zoned_model == 1 ? "host-aware" : "none");
            } else {
                printf("mode: dir\n");
                printf("sync_p50_us: %" PRIu64 "\n", d.sync_p50_us);
            }
            if (d.bound) {
                chunk_oid_hex(d.cluster_uuid, chex);
                printf("cluster: %s\n", chex);
                printf("node: %" PRIu32 "\n", d.node_id);
            } else {
                printf("cluster: (unbound)\n");
                printf("node: (unbound)\n");
            }
        }
        return had_err ? 1 : 0;
    }
    if (strcmp(argv[1], "list") == 0) {
        const char *paths[256];
        int npaths = 0;
        bool script_mode = false;
        for (int i = 2; i < argc; i++) {
            if (strcmp(argv[i], "-H") == 0) {
                script_mode = true;
            } else if (argv[i][0] != '-') {
                if (npaths >= (int)(sizeof paths / sizeof paths[0])) {
                    fprintf(stderr, "tsdb disk list: too many disks (max %zu)\n", sizeof paths / sizeof paths[0]);
                    return 2;
                }
                paths[npaths++] = argv[i];
            } else {
                fprintf(stderr, "usage: tsdb disk list [-H] PATH...\n");
                return 2;
            }
        }
        if (npaths == 0) {
            fprintf(stderr, "usage: tsdb disk list [-H] PATH...\n");
            return 2;
        }
        drop_root_multi(paths, npaths);
        int had_err = 0;
        int printed_hdr = 0;
        for (int i = 0; i < npaths; i++) {
            const char *path = paths[i];
            disk_meta d;
            int rc = disk_load(path, &d);
            if (rc != 0) {
                if (rc == TSDB_ERR_NOTFOUND)
                    fprintf(stderr, "tsdb disk list: %s: no %s metadata file\n", path, DISK_META_FILE);
                else if (rc != TSDB_ERR_CORRUPT || chunk_raw_is_path(path))
                    fprintf(stderr, "tsdb disk list: %s: %s\n", path, tsdb_strerror(rc));
                had_err = 1;
                continue;
            }
            if (!script_mode && !printed_hdr) {
                printf("%-28s %-5s %-7s %-8s %-6s %-12s %-10s %s\n",
                       "PATH", "MODE", "CLASS", "SIZE", "BLOCK", "ZONED", "BOUND", "ID");
                printed_hdr = 1;
            }
            char shex[33], szbuf[24], blkbuf[16], boundbuf[24];
            chunk_oid_hex(d.store_id, shex);
            const char *mode = "dir";
            const char *zoned = "-";
            snprintf(szbuf, sizeof szbuf, "-");
            snprintf(blkbuf, sizeof blkbuf, "-");
            if (chunk_raw_is_path(path)) {
                chunk_raw_probe_info pi;
                memset(&pi, 0, sizeof pi);
                (void)chunk_raw_probe(path, &pi, NULL, 0);
                mode = "raw";
                fmt_disk_size(pi.device_size, szbuf, sizeof szbuf);
                snprintf(blkbuf, sizeof blkbuf, "%" PRIu32, pi.block_size);
                zoned = pi.zoned_model == 2 ? "host-managed"
                        : pi.zoned_model == 1 ? "host-aware" : "none";
            }
            if (d.bound)
                snprintf(boundbuf, sizeof boundbuf, "node-%" PRIu32, d.node_id);
            else
                snprintf(boundbuf, sizeof boundbuf, "unbound");
            if (script_mode) {
                printf("%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
                       path, mode, disk_class_name(d.disk_class), szbuf, blkbuf, zoned, boundbuf, shex);
            } else {
                printf("%-28s %-5s %-7s %-8s %-6s %-12s %-10s %s\n",
                       path, mode, disk_class_name(d.disk_class), szbuf, blkbuf, zoned, boundbuf, shex);
            }
        }
        return had_err ? 1 : 0;
    }
    fprintf(stderr, "usage: tsdb disk init [--chunks] [--raw] [--force] PATH[:CLASS]...\n"
                    "       tsdb disk show PATH...\n"
                    "       tsdb disk list [-H] PATH...\n");
    return 2;
}

static void usage(void) __attribute__((noreturn));
static void usage(void)
{
    fprintf(stderr,
            "usage: tsdb <dir> <command> [args]\n"
            "       tsdb cluster secret|init|node add|status | create|add|list|offline|online|replace|get|set ... (tsdb cluster for the details)\n"
            "       tsdb disk init PATH[:CLASS]... [--chunks] [--raw] [--force] | show PATH... | list [-H] PATH...\n"
            "       tsdb --version\n"
            "\n"
            "  insert <series>                    read \"time,value\" lines from stdin\n"
            "  import [FILE]                      read \"series,time,value\" lines from FILE or stdin\n"
            "                                     (values by the series' type; null or empty: null;\n"
            "                                     new series are float32), or a stream of export:\n"
            "  export [-o FILE] [--series PATTERN]... [--from TIME] [--to TIME] [--zstd-level N] [--force]\n"
            "                                     write the series (all, or those matching a glob\n"
            "                                     PATTERN) with type, volume, retention and states to\n"
            "                                     FILE or stdout: what queries see, deletes applied;\n"
            "                                     read-only, also while tsdbd runs (one snapshot per\n"
            "                                     series). For backups and moving to a new version.\n"
            "                                     FILE is written as FILE.partial, then renamed; an\n"
            "                                     existing FILE.partial is refused unless --force\n"
            "  import [FILE] [--skip-existing|--merge|--replace] [--volume OLD=NEW]... [--volume-root OLD=NEW]...\n"
            "                [--create-volumes] [--no-retention] [--no-verify] [--batch-rows N]\n"
            "                                     read an export stream (checked first when FILE is a\n"
            "                                     file: a damaged one writes nothing). A series that\n"
            "                                     exists is refused, skipped, written into (last write\n"
            "                                     wins) or has the exported range replaced (FILE only);\n"
            "                                     --volume moves series of volume OLD to NEW (empty:\n"
            "                                     the database directory), --volume-root every volume\n"
            "                                     under OLD to the same place under NEW. Into an\n"
            "                                     existing database: a crash or a failure midway,\n"
            "                                     rerun it with --merge. Into a new database (missing\n"
            "                                     or empty directory): built in DIR.importing-PID,\n"
            "                                     synced once at the end, then renamed to DIR; an\n"
            "                                     interrupted import leaves no DIR (delete what the\n"
            "                                     next import names, then import again)\n"
            "  import --check [FILE]              verify an export stream without writing anything\n"
            "  import --server HOST:PORT[,...] [--login USER --password-file F] FILE [--volume OLD=NAME]...\n"
            "         [--skip-existing|--merge]   import an export stream into a running tsdbd or cluster\n"
            "  online options (--server):         --tls [--tls-ca FILE] [--tls-cert FILE --tls-key FILE]\n"
            "                                     [--tls-sni HOST] [--tls-min-version 1.2|1.3] [--tls-insecure]\n"
            "  query <series> <start> <end> [raw|count|sum|min|max|avg|all] [group] [--tz ZONE]\n"
            "        also range, stddev_pop, stddev_samp, var_pop, var_samp (stddev, var: the _pop ones)\n"
            "        first, last, delta (last - first), ohlc (first, max, min, last)\n"
            "        [--desc] [--limit N]         newest first; at most N rows or buckets\n"
            "        [--min V] [--max V] [--equals V]  only the values in the range, or equal to V (also lttb;\n"
            "                                     bool and state series: --equals alone)\n"
            "  query <series> <start> <end> lttb N  N points that keep the shape (for charts);\n"
            "                                     --desc and --limit as above\n"
            "  query <series> <start> <end> twa [group] [--linear] [--max-gap INTERVAL] [--tz ZONE]\n"
            "                                     time-weighted average: each value weighted by how\n"
            "                                     long it held (step; --linear: interpolated), not\n"
            "                                     across gaps over --max-gap; columns twa, area\n"
            "                                     (value x ms), covered_ms, count\n"
            "  query <series> <start> <end> resample STEP [--method M] [--max-gap INTERVAL]\n"
            "                                     a value at start, start + STEP, ...: M is previous (the\n"
            "                                     default), nearest, linear, pchip or akima; \\N where there\n"
            "                                     is none, or the readings are over --max-gap apart\n"
            "  create <series> [path] [--type T] [--unique-ts] [--lossy SPEC]\n"
            "                                     create a series of type T (float32, float64, int64, bool,\n"
            "                                     state, counter), lossless by default; --lossy opts in\n"
            "                                     (step10:E, step2:E, mantissa:M, bound:E, deadband:E[:GAP],\n"
            "                                     swingdoor:E[:GAP], none); also --server\n"
            "  lossy <series> [SPEC [--from TS]]  show or set a series' opt-in lossy compression; also --server\n"
            "  lossy rule add <sel> <SPEC> [--volume N|all] [--existing] [--from TS|all|now]\n"
            "                                     add rule (default --volume all; also --server)\n"
            "  lossy rule drop <id> [--volume N]  drop a lossy rule by id (default --volume 0; also --server)\n"
            "  lossy rule list [--volume N|all]   list active lossy rules (default --volume all; also --server)\n"
            "  summarize set <series> (--after DUR --interval DUR | off | --disable)\n"
            "                                     set or disable age-based summary policy; also --server\n"
            "  summarize get <series>             show a series' summary policy; also --server\n"
            "  summarize rule add (--all | --prefix P | --name N | --glob G) --after DUR --interval DUR\n"
            "                     [--existing] [--volume N|all]\n"
            "                                     add summary rule (default --volume all; also --server)\n"
            "  summarize rule drop <id> [--volume N]\n"
            "                                     drop a summary rule by id (default --volume 0; also --server)\n"
            "  summarize rule list [--volume N|all]\n"
            "                                     list active summary rules (default --volume all; also --server)\n"
            "  requantize [SERIES | --all] [--spec SPEC] [--dry-run] [--force]\n"
            "                                     offline rewrite of on-disk parts using active lossy setting\n"
            "                                     (or --spec); --dry-run estimates bytes & checks >10%% guard\n"
            "  series                             list series (type, volume, partition class)\n"
            "  volume add <path>                  add a volume: a directory for series of their own\n"
            "                                     (e.g. one per disk or NFS mount); also while tsdbd runs\n"
            "  volume list                        list the volumes, the database directory first\n"
            "  volume diverged [PATH] [--clear]   the DIVERGED records of volume PATH (default: DIR), whose\n"
            "                                     settled data did not match; --clear (with the writer stopped)\n"
            "                                     removes them so it is served again; refused on a cluster volume\n"
            "  tier add PATH[:CLASS] [--single-copy] [--allow-shared-device]\n"
            "                                     add a local tier chunk store (class: nvme, ssd, hdd or\n"
            "                                     unknown, recorded as stated; --single-copy permits m=0\n"
            "                                     when redundant underneath); appends to TIERS beside a\n"
            "                                     running tsdbd (takes effect at next open)\n"
            "  tier set [--redundancy K+M] [--after DUR] [--high-pct N] [--volume N]\n"
            "                                     change tier settings (whole database or --volume N;\n"
            "                                     also --young-high-pct, --rebuild-mb-s, --scrub-mb-s,\n"
            "                                     --scrub-days); appends to TIERS beside a running tsdbd\n"
            "                                     (takes effect at next open)\n"
            "  tier lost STORE (--replace PATH | --shrink)\n"
            "                                     declare a tier store permanently lost and rebuild onto\n"
            "                                     a replacement or shrink onto the remaining stores\n"
            "  tier salvage [--partition P] [--force]\n"
            "                                     drop settled objects with more than m stores lost\n"
            "  tier status [--json]               tier stores, bytes per volume and store, margin,\n"
            "                                     settles waiting, days to full, damage and progress\n"
            "  latest NAME... [--with-nulls] [--end TIME]\n"
            "                                     the newest value of each series, one line each: name, time,\n"
            "                                     value (no row: \\N \\N; with --with-nulls a null row: time \\N);\n"
            "                                     --end: only rows before TIME\n"
            "  feed enable [--retention AGE] [--max-bytes N[K|M|G|T]] [--min-free-pct N]\n"
            "                                     keep the WAL segments a flush no longer needs, for the change\n"
            "                                     feed (default 24h and 64G per volume, 10%% free space); not\n"
            "                                     beside a running tsdbd\n"
            "  feed disable                       stop keeping them and remove the kept segments\n"
            "  feed info                          per volume: on or off, feed id, limits, floor, kept segments\n"
            "  feed new-id                        a new feed id for every volume (after restoring a backup)\n"
            "  feed slot add|reset NAME [--owner U] [--max-age AGE] [--max-bytes N] [--volume V]... [--reset]\n"
            "  feed slot drop NAME                remove a durable change-feed slot\n"
            "  feed slot list                     list durable change-feed slots and their per-volume lag\n"
            "  feed slot advance NAME VOL:FEED_ID:EVENT:CHECK [--resynced]\n"
            "  stats                              rows, parts, size, compression ratio, where the bytes go\n"
            "  stats series NAME...               rows, bytes, parts and range of each series\n"
            "  stats tenants [PREFIX...] [--volumes] [--tenants FILE]\n"
            "                                     rows and bytes per tenant: the series whose name starts with\n"
            "                                     a prefix (the longest wins; the rest are \"(none)\"); prefixes\n"
            "                                     from the arguments and FILE (one per line, # comments)\n"
            "  stats hot [reads|writes|bytes] [-k N]  the series with the most bytes per row (reads and writes\n"
            "                                     are counted by a running server, so they are empty here)\n"
            "  stats series|tenants|hot ... --server HOST:PORT [--login NAME [--login-password-file F]]\n"
            "                                     the same through a running tsdbd (no directory), as the user\n"
            "                                     who logs in: only the tenants and series that user may see;\n"
            "                                     tenants also takes --caller (what its own requests cost) and\n"
            "                                     --hot K (its hottest series); hot takes reads|writes|bytes -k N\n"
            "  parts                              list active parts (partition class and range)\n"
            "  optimize                           merge every partition into one part\n"
            "  drop-before <time>                 drop whole partitions ending before <time>\n"
            "  delete <series> <start> <end>      delete the series' values in [start, end)\n"
            "  retention <series> [<age>|off]     show or set how long the series keeps values\n"
            "  retention --all [<age>|off]        show or set default retention for all (existing + future) series in existing volumes\n"
            "  retention --list <age>|off <s1> [s2...]\n"
            "                                     set retention for a list of specified series\n"
            "                                     (e.g. 30d, 12h; off keeps them for ever)\n"
            "  user add|passwd|drop|alter|grant|revoke|list|compact ...\n"
            "                                     the users of tsdbd's login (USERS), also while tsdbd\n"
            "                                     runs (`compact` is <dir>-only); `tsdb <dir> user` for details\n"
            "  user add|passwd|drop|alter|grant|revoke|list|whoami ... --server HOST:PORT --login NAME\n"
            "                                     the same through a running tsdbd (no directory; `whoami`\n"
            "                                     is --server-only; takes [--login-password-file F])\n"
            "\n"
            "times: 1700000000000 (ms), 2024-01-31, \"2024-01-31 12:00:00.250\", 2024-01-31T12:00:00Z,\n"
            "       now, now-1h, min, max.  ranges are [start, end).\n"
            "groups: 500ms, 10s, 15m, 6h (fixed length); 1d, 1w, 1mo, 1q, 1y (calendar, in --tz,\n"
            "        e.g. Europe/Oslo; default UTC). Output is ClickHouse-style TSV, times in UTC;\n"
            "        names escaped (\\t, \\n, \\\\, other control bytes as \\xNN).\n"
            "root:   run as root on a <dir> another user owns, tsdb becomes that user and group first,\n"
            "        for every command (the owner could put links in <dir> that root would follow), and\n"
            "        opens the files it names (--password-file, -o, import FILE) as that user too.\n");
    exit(2);
}

int user_main(const char *dir, int argc, char **argv); /* tools/users-cli.c */
int cluster_cli(int argc, char **argv);                /* tools/cluster-cli.c */
int cli_connect(const char *server, const char *login, const char *login_pwfile, tsdbc **out); /* users-cli.c */
int cli_tls_strip(int *argc, char **argv, int start);                                          /* users-cli.c */

static void die(const char *what, int rc)
{
    fprintf(stderr, "tsdb: %s: %s\n", what, tsdb_strerror(rc));
    exit(1);
}

/* ------------------------------------------------------------------ import */

static const char *type_names[] = {"float32", "float64", "int64", "bool", "state", "counter"};

static int parse_type(const char *s)
{
    for (int t = 0; t < 6; t++)
        if (strcmp(s, type_names[t]) == 0)
            return t;
    return -1;
}

/* One batch per value type: a batch is written with one tsdb_insert_values. */
typedef struct batch {
    tsdb_type type;
    tsdb_sid *s;
    int64_t *t;
    uint8_t *v;     /* values of the type (bool: bytes) */
    uint8_t *valid; /* bitmap */
    bool nulls;
    size_t n, cap;
} batch;

static size_t api_width(tsdb_type t) { return t == TSDB_BOOL ? 1 : t == TSDB_FLOAT32 || t == TSDB_STATE ? 4 : 8; }

static void batch_flush(tsdb *db, batch *b, size_t *total)
{
    if (!b->n)
        return;
    tsdb_values col = {b->type, b->v, b->nulls ? b->valid : NULL};
    int rc = tsdb_insert_values(db, b->s, b->t, &col, b->n);
    if (rc)
        die("insert", rc);
    *total += b->n;
    b->n = 0;
    b->nulls = false;
}

static void batch_push(batch *b, tsdb_sid s, int64_t t, const void *v, bool known)
{
    if (b->n == b->cap) {
        b->cap = b->cap ? b->cap * 2 : 65536;
        b->s = realloc(b->s, b->cap * sizeof *b->s);
        b->t = realloc(b->t, b->cap * sizeof *b->t);
        b->v = realloc(b->v, b->cap * 8);
        b->valid = realloc(b->valid, b->cap / 8);
        if (!b->s || !b->t || !b->v || !b->valid)
            die("import", TSDB_ERR_NOMEM);
    }
    size_t w = api_width(b->type), i = b->n;
    b->s[i] = s;
    b->t[i] = t;
    memcpy(b->v + i * w, v, w);
    if (i % 8 == 0)
        b->valid[i / 8] = 0;
    b->valid[i / 8] |= (uint8_t)(known << (i % 8));
    b->nulls |= !known;
    b->n++;
}

/* Writes a name into TSV output escaped as ClickHouse does (\\t, \\n, \\\\, other control bytes as \\xNN):
 * names may hold any byte but NUL, and a raw tab, newline or ESC would forge rows or reach the terminal. */
static void put_name(FILE *f, const char *s)
{
    for (const unsigned char *p = (const unsigned char *)(s ? s : ""); *p; p++) {
        if (*p == '\t')
            fputs("\\t", f);
        else if (*p == '\n')
            fputs("\\n", f);
        else if (*p == '\\')
            fputs("\\\\", f);
        else if (*p < 0x20 || *p == 0x7f)
            fprintf(f, "\\x%02x", *p);
        else
            fputc(*p, f);
    }
}

/* die() for a name read from an import file: escaped, so its bytes cannot drive the terminal. */
static void die_name(const char *name, int rc)
{
    fputs("tsdb: ", stderr);
    put_name(stderr, name);
    fprintf(stderr, ": %s\n", tsdb_strerror(rc));
    exit(1);
}

/* Parses a value of `type` into out (its API layout); false if it does not parse. */
static bool parse_value(tsdb *db, tsdb_sid series, tsdb_type type, const char *vs, uint8_t out[8], bool *known)
{
    *known = !(vs[0] == '\0' || strcmp(vs, "null") == 0 || strcmp(vs, "NULL") == 0 || strcmp(vs, "\\N") == 0);
    memset(out, 0, 8);
    if (!*known)
        return true;
    /* Out of range is refused, not clamped to the largest value or to inf, and the bit patterns reserved for
     * null are refused rather than stored as a null nobody wrote (as the Pulsar sink does). An explicit
     * "inf" is a value; "1e999" is an overflow. */
    char *end;
    errno = 0;
    switch (type) {
    case TSDB_FLOAT32: {
        float f = strtof(vs, &end);
        uint32_t bits;
        memcpy(&bits, &f, 4);
        memcpy(out, &f, 4);
        return end != vs && !*end && !(errno == ERANGE && isinf(f)) && bits != TSDB_NULL_F32_BITS;
    }
    case TSDB_FLOAT64: {
        double d = strtod(vs, &end);
        uint64_t bits;
        memcpy(&bits, &d, 8);
        memcpy(out, &d, 8);
        return end != vs && !*end && !(errno == ERANGE && isinf(d)) && bits != TSDB_NULL_F64_BITS;
    }
    case TSDB_INT64:
    case TSDB_COUNTER: {
        long long x = strtoll(vs, &end, 10);
        int64_t i = x;
        memcpy(out, &i, 8);
        return end != vs && !*end && errno != ERANGE && i != INT64_MIN;
    }
    case TSDB_BOOL:
        out[0] = strcmp(vs, "1") == 0 || strcmp(vs, "true") == 0;
        return out[0] || strcmp(vs, "0") == 0 || strcmp(vs, "false") == 0;
    default: {
        uint32_t code;
        int rc = tsdb_state(db, series, vs, &code);
        if (rc)
            die(vs, rc);
        memcpy(out, &code, 4);
        return true;
    }
    }
}

static int cmd_import(tsdb *db, const char *fixed_series, FILE *in)
{
    tsdb_sid fixed = 0;
    tsdb_type fixed_type = TSDB_FLOAT32;
    int rc;
    if (fixed_series && ((rc = tsdb_series(db, fixed_series, &fixed)) != 0 ||
                         (rc = tsdb_series_type(db, fixed, &fixed_type)) != 0))
        die(fixed_series, rc);
    batch b[6] = {{.type = TSDB_FLOAT32}, {.type = TSDB_FLOAT64}, {.type = TSDB_INT64},
                  {.type = TSDB_BOOL},    {.type = TSDB_STATE},   {.type = TSDB_COUNTER}};
    char *line = NULL;
    size_t cap = 0, lineno = 0, total = 0;
    ssize_t len;
    /* remember the last series name to avoid a dictionary lookup per line; a copy of its full length, so a
     * name is never mistaken for a longer one that shares its first bytes */
    char *last_name = NULL;
    size_t last_cap = 0;
    tsdb_sid last_id = 0;
    tsdb_type last_type = TSDB_FLOAT32;
    double t0 = now_s();
    while ((len = getline(&line, &cap, in)) > 0) {
        lineno++;
        while (len > 0 && (line[len - 1] == '\n' || line[len - 1] == '\r'))
            line[--len] = '\0';
        if (len == 0 || line[0] == '#')
            continue;
        char *fields[3];
        int nf = 0;
        char *p = line;
        fields[nf++] = p;
        while (*p && nf < 3) {
            if (*p == ',' || *p == '\t') {
                *p = '\0';
                fields[nf++] = p + 1;
            }
            p++;
        }
        int need = fixed_series ? 2 : 3;
        if (nf != need) {
            fprintf(stderr, "tsdb: line %zu: expected %d fields\n", lineno, need);
            return 1;
        }
        tsdb_sid id = fixed;
        tsdb_type type = fixed_type;
        if (!fixed_series) {
            if (!last_name || strcmp(fields[0], last_name) != 0) {
                if ((rc = tsdb_series(db, fields[0], &last_id)) != 0 ||
                    (rc = tsdb_series_type(db, last_id, &last_type)) != 0)
                    die_name(fields[0], rc);
                size_t n = strlen(fields[0]) + 1;
                if (n > last_cap) {
                    free(last_name);
                    if (!(last_name = malloc(last_cap = n)))
                        die("out of memory", TSDB_ERR_NOMEM);
                }
                memcpy(last_name, fields[0], n);
            }
            id = last_id;
            type = last_type;
        }
        int64_t t;
        uint8_t v[8];
        bool known;
        const char *ts = fields[need - 2], *vs = fields[need - 1];
        if (!parse_time(ts, &t) || !parse_value(db, id, type, vs, v, &known)) {
            fprintf(stderr, "tsdb: line %zu: cannot parse \"", lineno);
            put_name(stderr, ts);
            fputc(',', stderr);
            put_name(stderr, vs);
            fprintf(stderr, "\" as time, %s\n", type_names[type]);
            return 1;
        }
        batch_push(&b[type], id, t, v, known);
        if (b[type].n >= (1u << 20))
            batch_flush(db, &b[type], &total);
    }
    for (int k = 0; k < 6; k++) {
        batch_flush(db, &b[k], &total);
        free(b[k].s);
        free(b[k].t);
        free(b[k].v);
        free(b[k].valid);
    }
    double dt = now_s() - t0;
    fprintf(stderr, "inserted %zu rows in %.2f s (%.0f rows/s)\n", total, dt, total / (dt > 0 ? dt : 1));
    free(line);
    free(last_name);
    return 0;
}

/* ------------------------------------------------------------------- query */

typedef struct raw_state_row {
    int64_t ts;
    uint32_t code;
    uint8_t is_null;
} raw_state_row;

typedef struct raw_out {
    FILE *f;
    size_t n;
    tsdb *db;
    tsdbc *c;
    tsdb_sid series;
    raw_state_row *srows; /* buffered remote TSDB_STATE rows: resolved only after query stream completes */
    size_t srows_n, srows_cap;
} raw_out;

static int print_raw(void *ctx, const int64_t *ts, const tsdb_values *col, size_t n)
{
    raw_out *o = ctx;
    if (o->c && col->type == TSDB_STATE) {
        /* Never issue tsdbc_state_name() inside a streaming read_values callback on the same tsdbc connection:
         * buffer the rows and resolve distinct state codes once the query reply finishes. */
        if (o->srows_n + n > o->srows_cap) {
            size_t cap = o->srows_cap ? o->srows_cap : 1024;
            while (cap < o->srows_n + n)
                cap *= 2;
            raw_state_row *nr = realloc(o->srows, cap * sizeof *nr);
            if (!nr)
                return TSDB_ERR_NOMEM;
            o->srows = nr;
            o->srows_cap = cap;
        }
        const uint32_t *codes = (const uint32_t *)col->values;
        for (size_t i = 0; i < n; i++) {
            uint8_t is_null = col->valid && !((col->valid[i >> 3] >> (i & 7)) & 1);
            o->srows[o->srows_n++] = (raw_state_row){ts[i], is_null ? 0u : codes[i], is_null};
        }
        o->n += n;
        return 0;
    }
    char tb[40];
    for (size_t i = 0; i < n; i++) {
        format_time(ts[i], tb, sizeof tb);
        if (col->valid && !((col->valid[i >> 3] >> (i & 7)) & 1)) {
            fprintf(o->f, "%s\t\\N\n", tb); /* null, as ClickHouse writes it in TSV */
            continue;
        }
        switch (col->type) {
        case TSDB_FLOAT32: fprintf(o->f, "%s\t%.9g\n", tb, ((const float *)col->values)[i]); break;
        case TSDB_FLOAT64: fprintf(o->f, "%s\t%.17g\n", tb, ((const double *)col->values)[i]); break;
        case TSDB_INT64:
        case TSDB_COUNTER: fprintf(o->f, "%s\t%" PRId64 "\n", tb, ((const int64_t *)col->values)[i]); break;
        case TSDB_BOOL: fprintf(o->f, "%s\t%s\n", tb, ((const uint8_t *)col->values)[i] ? "true" : "false"); break;
        default: {
            const char *name = tsdb_state_name(o->db, o->series, ((const uint32_t *)col->values)[i]);
            fprintf(o->f, "%s\t", tb);
            put_name(o->f, name ? name : "?");
            fputc('\n', o->f);
        }
        }
    }
    o->n += n;
    return 0;
}

static void flush_remote_states(raw_out *o)
{
    if (!o->srows_n) {
        free(o->srows);
        o->srows = NULL;
        return;
    }
    struct {
        uint32_t code;
        char *name;
    } *cache = NULL;
    size_t nc = 0, cap = 0;
    char *sbuf = malloc(65536);
    if (!sbuf)
        die("query", TSDB_ERR_NOMEM);
    char tb[40];
    for (size_t i = 0; i < o->srows_n; i++) {
        format_time(o->srows[i].ts, tb, sizeof tb);
        if (o->srows[i].is_null) {
            fprintf(o->f, "%s\t\\N\n", tb);
            continue;
        }
        uint32_t code = o->srows[i].code;
        const char *name = NULL;
        for (size_t j = 0; j < nc; j++) {
            if (cache[j].code == code) {
                name = cache[j].name;
                break;
            }
        }
        if (!name) {
            int rc = tsdbc_state_name(o->c, o->series, code, sbuf, 65536);
            if (rc != 0 && rc != TSDB_ERR_NOTFOUND)
                die("state_name", rc);
            if (nc == cap) {
                size_t ncap = cap ? cap * 2 : 32;
                void *p = realloc(cache, ncap * sizeof *cache);
                if (!p)
                    die("query", TSDB_ERR_NOMEM);
                cache = p;
                cap = ncap;
            }
            cache[nc].code = code;
            cache[nc].name = strdup(rc == 0 ? sbuf : "?");
            if (!cache[nc].name)
                die("query", TSDB_ERR_NOMEM);
            name = cache[nc++].name;
        }
        fprintf(o->f, "%s\t", tb);
        put_name(o->f, name);
        fputc('\n', o->f);
    }
    for (size_t j = 0; j < nc; j++)
        free(cache[j].name);
    free(cache);
    free(sbuf);
    free(o->srows);
    o->srows = NULL;
    o->srows_n = o->srows_cap = 0;
}

/* 1234567 -> "1.23 million", ClickHouse style */
static void readable(double x, const char *unit, char *buf, size_t len)
{
    static const char *big[] = {"", " thousand", " million", " billion", " trillion"};
    int k = 0;
    while (x >= 1000 && k < 4) {
        x /= 1000;
        k++;
    }
    snprintf(buf, len, k ? "%.2f%s%s" : "%.0f%s%s", x, big[k], unit);
}

static void readable_bytes(double b, char *buf, size_t len)
{
    static const char *u[] = {"B", "KB", "MB", "GB", "TB"};
    int k = 0;
    while (b >= 1000 && k < 4) {
        b /= 1000;
        k++;
    }
    snprintf(buf, len, "%.2f %s", b, u[k]);
}

static void print_lossy_notice(const tsdb_query_stats *st)
{
    if (!st || !st->lossy_flags)
        return;
    bool has_abs = (st->lossy_flags & TSDB_LOSSY_F_ABS) != 0 && st->max_abs_error > 0.0;
    bool has_rel = (st->lossy_flags & TSDB_LOSSY_F_REL) != 0 && st->max_rel_error > 0.0;
    bool has_db = (st->lossy_flags & TSDB_LOSSY_F_DEADBAND) != 0;
    bool has_sd = (st->lossy_flags & TSDB_LOSSY_F_SWINGDOOR) != 0;
    if (has_abs && has_rel)
        fprintf(stderr, "values within ±%.12g and ±%.6g%% (lossy)\n", st->max_abs_error, st->max_rel_error * 100.0);
    else if (has_abs)
        fprintf(stderr, "values within ±%.12g (lossy)\n", st->max_abs_error);
    else if (has_rel)
        fprintf(stderr, "values within ±%.6g%% (lossy)\n", st->max_rel_error * 100.0);
    if (has_db)
        fprintf(stderr,
                "rows filtered (deadband ±%.12g): counts, sums and plain means count kept rows only; use the TWA\n",
                st->max_abs_error);
    if (has_sd)
        fprintf(stderr,
                "rows filtered (swinging door ±%.12g): counts, sums and plain means count kept rows only; use the TWA\n",
                st->max_abs_error);
    if ((st->lossy_flags & TSDB_LOSSY_F_SUMMARY) != 0 || st->rows_from_summary > 0)
        fprintf(stderr, "rows answered from summaries: %" PRIu64 "%s\n", st->rows_from_summary,
                (st->lossy_flags & TSDB_LOSSY_F_SUMMARY_APPROX) ? " (approximate)" : "");
}

/* What the query did, as ClickHouse's client reports it, plus where the rows came from. */
static void print_stats_impl(tsdbc *c, const char *what)
{
    tsdb_query_stats st = {0};
    if (c) {
        int rc = tsdbc_last_query_stats(c, &st);
        if (rc != 0)
            die("last_query_stats", rc);
    } else {
        tsdb_last_query_stats(&st);
    }
    double t = st.elapsed_s > 0 ? st.elapsed_s : 1e-9;
    char rows[48], bytes[32], rate[48], brate[32], read[32];
    readable((double)st.rows, " rows", rows, sizeof rows);
    readable_bytes((double)st.bytes, bytes, sizeof bytes);
    readable((double)st.rows / t, " rows/s", rate, sizeof rate);
    readable_bytes((double)st.bytes / t, brate, sizeof brate);
    readable_bytes((double)st.bytes_read, read, sizeof read);
    fprintf(stderr,
            "%" PRIu64 " %s in set. Elapsed: %.*f sec. Processed %s, %s (%s, %s/s)\n"
            "%" PRIu64 " parts, %" PRIu64 " granules (%" PRIu64 " from their statistics); %" PRIu64
            " rows decoded from %s, %" PRIu64 " in memory\n",
            st.result_rows, what, st.elapsed_s < 0.01 ? 6 : 3, st.elapsed_s, rows, bytes, rate, brate, st.parts, st.granules,
            st.granules_from_stats, st.rows_decoded, read, st.memtable_rows);
    print_lossy_notice(&st);
}

/* "15m", "6h", "1d", "1w", "1mo", "1q", "1y" -> a group; plain numbers and
 * "500ms" give a fixed interval in milliseconds instead. */
static bool parse_group(const char *s, tsdb_group *g, int64_t *interval_ms)
{
    char *end;
    errno = 0;
    long n = strtol(s, &end, 10);
    if (end == s || n <= 0)
        return false;
    static const struct {
        const char *suffix;
        tsdb_unit unit;
    } units[] = {{"s", TSDB_SECOND}, {"m", TSDB_MINUTE}, {"h", TSDB_HOUR},   {"d", TSDB_DAY},
                 {"w", TSDB_WEEK},   {"mo", TSDB_MONTH}, {"q", TSDB_QUARTER}, {"y", TSDB_YEAR}};
    for (size_t i = 0; i < sizeof units / sizeof *units; i++)
        if (strcmp(end, units[i].suffix) == 0) {
            if (errno == ERANGE || n > (long)UINT32_MAX) /* not cut to 32 bits: 4294967297h is not 1h */
                return false;
            g->unit = units[i].unit;
            g->count = (uint32_t)n;
            return true;
        }
    return parse_interval(s, interval_ms) && *interval_ms > 0;
}

static int query_twa(tsdb *db, tsdbc *c, tsdb_sid id, int64_t start, int64_t end, const tsdb_group *g, int64_t interval,
                     tsdb_twa_opts *tw, const tsdb_query_opts *q)
{
    tw->order = q->order;
    tw->limit = q->limit;
    tsdb_twa_bucket *b;
    size_t nb;
    int rc = c ? (g ? tsdbc_query_twa_group(c, id, start, end, g, tw, &b, &nb)
                    : tsdbc_query_twa(c, id, start, end, interval, tw, &b, &nb))
               : (g ? tsdb_query_twa_group_local(db, id, start, end, g, tw, &b, &nb)
                    : tsdb_query_twa(db, id, start, end, interval, tw, &b, &nb));
    if (rc)
        die("query", rc);
    printf("time\ttwa\tarea\tcovered_ms\tcount\n");
    char tb[40], twa[32];
    for (size_t i = 0; i < nb; i++) {
        format_time(b[i].start, tb, sizeof tb);
        if (b[i].covered_ms)
            snprintf(twa, sizeof twa, "%.17g", b[i].twa);
        else
            snprintf(twa, sizeof twa, "\\N"); /* readings, but none held for any time */
        printf("%s\t%s\t%.17g\t%" PRId64 "\t%" PRIu64 "\n", tb, twa, b[i].area, b[i].covered_ms, b[i].count);
    }
    free(b);
    print_stats_impl(c, "buckets");
    return 0;
}

/* A value of --min, --max or --equals for a series of this type; false: not one. A bool or state value becomes its
 * integer; a state name that the volume does not know matches nothing (*unknown). */
typedef struct filter_val {
    double d;
    int64_t i;
} filter_val;

static bool parse_filter_val(tsdb *db, tsdbc *c, tsdb_sid id, tsdb_type t, const char *s, filter_val *v, bool *unknown)
{
    char *e;
    errno = 0;
    if (t == TSDB_BOOL) {
        v->i = strcmp(s, "true") == 0 || strcmp(s, "1") == 0;
        return v->i || strcmp(s, "false") == 0 || strcmp(s, "0") == 0;
    }
    if (t == TSDB_STATE) {
        uint32_t code = 0;
        int rc = c ? tsdbc_state_lookup(c, id, s, &code) : tsdb_state_lookup(db, id, s, &code);
        if (rc == TSDB_ERR_NOTFOUND)
            *unknown = true;
        else if (rc)
            die(s, rc);
        v->i = code;
        return true;
    }
    if (t == TSDB_INT64 || t == TSDB_COUNTER) {
        v->i = strtoll(s, &e, 10);
        return e != s && !*e && errno == 0;
    }
    v->d = strtod(s, &e);
    return e != s && !*e && !isnan(v->d);
}

/* --min, --max and --equals as the query's filter. Returns 0, 1 when nothing can match, or -1 (said why). */
static int make_filter(tsdb *db, tsdbc *c, tsdb_sid id, tsdb_type t, const char *lo, const char *hi, const char *eq,
                       tsdb_value_filter *f)
{
    bool ints = t != TSDB_FLOAT32 && t != TSDB_FLOAT64, unknown = false;
    *f = (tsdb_value_filter){.kind = ints ? TSDB_FILTER_INT : TSDB_FILTER_FLOAT, .min = -INFINITY, .max = INFINITY,
                             .imin = INT64_MIN, .imax = INT64_MAX};
    if (eq ? lo || hi : t == TSDB_BOOL || t == TSDB_STATE) {
        fprintf(stderr, eq ? "tsdb: --equals goes without --min and --max\n"
                           : "tsdb: a bool or state series is filtered with --equals\n");
        return -1;
    }
    if (eq)
        lo = hi = eq;
    const char *txt[2] = {lo, hi};
    for (int k = 0; k < 2; k++) {
        filter_val v = {0, 0};
        if (!txt[k])
            continue;
        if (!parse_filter_val(db, c, id, t, txt[k], &v, &unknown)) {
            fprintf(stderr, "tsdb: \"%s\" is not a value of this series\n", txt[k]);
            return -1;
        }
        if (k == 0)
            f->min = ints ? f->min : v.d, f->imin = v.i;
        else
            f->max = ints ? f->max : v.d, f->imax = v.i;
    }
    /* a range nothing lies in is an empty answer here, as an unknown series is */
    return unknown || (ints ? f->imin > f->imax : f->min > f->max);
}

/* first, last, delta and ohlc */
static int query_first_last(tsdb *db, tsdbc *c, tsdb_sid id, tsdb_type t, int64_t start, int64_t end,
                            const tsdb_group *g, int64_t interval, const tsdb_query_opts *q, const char *mode)
{
    bool ints = t != TSDB_FLOAT32 && t != TSDB_FLOAT64, ohlc = strcmp(mode, "ohlc") == 0;
    bool delta = strcmp(mode, "delta") == 0, first = strcmp(mode, "first") == 0;
    if (t == TSDB_STATE && (ohlc || delta)) {
        fprintf(stderr, "tsdb: a state series has no %s\n", mode);
        return 1;
    }
    tsdb_first_last_bucket *b = NULL;
    size_t nb = 0;
    int rc = c ? (g ? tsdbc_query_first_last_group(c, id, start, end, g, q, &b, &nb)
                    : tsdbc_query_first_last(c, id, start, end, interval, q, &b, &nb))
               : (g ? tsdb_query_first_last_group_local(db, id, start, end, g, q, &b, &nb)
                    : tsdb_query_first_last(db, id, start, end, interval, q, &b, &nb));
    if (rc)
        die("query", rc);
    if (ohlc)
        printf("time\topen\thigh\tlow\tclose\n");
    for (size_t i = 0; i < nb; i++) {
        const tsdb_first_last_bucket *x = &b[i];
        char tb[40];
        format_time(x->b.start, tb, sizeof tb);
        bool no_first = x->first_ts == TSDB_TS_MIN; /* unknown, over a summarized interval that began with a null */
        if (!x->b.count || (no_first && (first || delta))) {
            printf(ohlc ? "%s\t\\N\t\\N\t\\N\t\\N\n" : "%s\t\\N\n", tb);
        } else if (t == TSDB_STATE) {
            uint32_t code = (uint32_t)(first ? x->ifirst : x->ilast);
            char buf[65536];
            const char *name = buf;
            if (!c)
                name = tsdb_state_name(db, id, code);
            else if (tsdbc_state_name(c, id, code, buf, sizeof buf) != 0)
                name = NULL;
            printf("%s\t", tb);
            put_name(stdout, name ? name : "?");
            putchar('\n');
        } else if (ints) {
            char open[32] = "\\N";
            if (!no_first)
                snprintf(open, sizeof open, "%" PRId64, x->ifirst);
            if (ohlc)
                printf("%s\t%s\t%" PRId64 "\t%" PRId64 "\t%" PRId64 "\n", tb, open, x->b.imax, x->b.imin, x->ilast);
            else if (delta) { /* exact: 65 bits hold any difference */
                bool neg = x->ilast < x->ifirst;
                uint64_t a = neg ? (uint64_t)x->ifirst - (uint64_t)x->ilast : (uint64_t)x->ilast - (uint64_t)x->ifirst;
                printf("%s\t%s%" PRIu64 "\n", tb, neg ? "-" : "", a);
            } else
                printf("%s\t%" PRId64 "\n", tb, first ? x->ifirst : x->ilast);
        } else if (ohlc) {
            char open[32] = "\\N";
            if (!no_first)
                snprintf(open, sizeof open, "%.17g", x->first);
            printf("%s\t%s\t%.17g\t%.17g\t%.17g\n", tb, open, x->b.max, x->b.min, x->last);
        } else
            printf("%s\t%.17g\n", tb, delta ? x->last - x->first : first ? x->first : x->last);
    }
    free(b);
    print_stats_impl(c, "buckets");
    return 0;
}

static int cmd_query_impl(tsdb *db, tsdbc *c, int argc, char **argv)
{
    /* positional arguments, then --tz, --desc, --limit anywhere after them */
    const char *pos[5] = {0};
    int npos = 0;
    tsdb_query_opts q = {.order = TSDB_ASC};
    const char *zone = NULL, *vmin = NULL, *vmax = NULL, *veq = NULL, *method = NULL;
    tsdb_twa_opts tw = {.method = TSDB_TWA_STEP, .order = TSDB_ASC};
    for (int i = 0; i < argc; i++) {
        if (strcmp(argv[i], "--linear") == 0)
            tw.method = TSDB_TWA_LINEAR;
        else if (strcmp(argv[i], "--max-gap") == 0 && i + 1 < argc) {
            if (!parse_interval(argv[++i], &tw.max_gap_ms) || tw.max_gap_ms < 0) {
                fprintf(stderr, "tsdb: cannot parse --max-gap \"%s\"\n", argv[i]);
                return 1;
            }
        } else if (strcmp(argv[i], "--desc") == 0)
            q.order = TSDB_DESC;
        else if (strcmp(argv[i], "--approximate") == 0) {
            q.flags |= TSDB_QOPT_APPROXIMATE;
            tw.flags |= TSDB_QOPT_APPROXIMATE;
        } else if (strcmp(argv[i], "--limit") == 0 && i + 1 < argc) {
            /* digits only: "abc" would be 0 (no limit) and "-1" the largest number */
            const char *l = argv[++i];
            char *e;
            errno = 0;
            q.limit = isdigit((unsigned char)l[0]) ? strtoull(l, &e, 10) : 0;
            if (!isdigit((unsigned char)l[0]) || *e || errno == ERANGE || q.limit == 0) {
                fprintf(stderr, "tsdb: --limit wants a positive number, not \"%s\"\n", l);
                return 2;
            }
        }
        else if (strcmp(argv[i], "--tz") == 0 && i + 1 < argc)
            zone = argv[++i];
        else if (strcmp(argv[i], "--min") == 0 && i + 1 < argc)
            vmin = argv[++i];
        else if (strcmp(argv[i], "--max") == 0 && i + 1 < argc)
            vmax = argv[++i];
        else if (strcmp(argv[i], "--equals") == 0 && i + 1 < argc)
            veq = argv[++i];
        else if (strcmp(argv[i], "--method") == 0 && i + 1 < argc)
            method = argv[++i];
        else if (npos < 5)
            pos[npos++] = argv[i];
        else
            usage();
    }
    if (npos < 3)
        usage();
    tsdb_sid id;
    int rc = c ? tsdbc_series(c, pos[0], 0, &id) : tsdb_series_lookup(db, pos[0], &id);
    if (rc == TSDB_ERR_NOTFOUND)
        return 0; /* unknown series: empty result */
    if (rc)
        die(pos[0], rc);
    int64_t start, end, interval = 0;
    if (!parse_time(pos[1], &start) || !parse_time(pos[2], &end)) {
        fprintf(stderr, "tsdb: cannot parse time range\n");
        return 1;
    }
    const char *mode = npos > 3 ? pos[3] : "raw";
    bool resample = strcmp(mode, "resample") == 0;
    if (method && !resample) {
        fprintf(stderr, "tsdb: --method is for resample\n");
        return 1;
    }
    if (vmin || vmax || veq) {
        if (resample || strcmp(mode, "twa") == 0) {
            fprintf(stderr, "tsdb: %s takes no value filter\n", mode);
            return 1;
        }
        tsdb_type t = TSDB_FLOAT32;
        rc = c ? tsdbc_series_type(c, id, &t) : tsdb_series_type(db, id, &t);
        if (rc)
            die(pos[0], rc);
        int none = make_filter(db, c, id, t, vmin, vmax, veq, &q.filter);
        if (none)
            return none < 0 ? 1 : 0;
    }
    if (resample) {
        static const char *const methods[] = {"previous", "nearest", "linear", "pchip", "akima"};
        tsdb_resample_opts ro = {.method = tw.method == TSDB_TWA_LINEAR ? TSDB_RESAMPLE_LINEAR : TSDB_RESAMPLE_PREVIOUS,
                                 .max_gap_ms = tw.max_gap_ms, .order = q.order, .limit = q.limit, .flags = q.flags};
        size_t m = 0;
        while (method && m < 5 && strcmp(method, methods[m]) != 0)
            m++;
        int64_t step = 0;
        if (m == 5 || npos < 5 || !parse_interval(pos[4], &step) || step <= 0) {
            fprintf(stderr, m == 5 ? "tsdb: --method wants previous, nearest, linear, pchip or akima\n"
                                   : "tsdb: resample needs a step, as 10s or 5m\n");
            return 1;
        }
        if (method)
            ro.method = (tsdb_resample_method)m;
        raw_out o = {.f = stdout, .db = db, .c = c, .series = id};
        rc = c ? tsdbc_query_resample(c, id, start, end, step, &ro, print_raw, &o)
               : tsdb_query_resample(db, id, start, end, step, &ro, print_raw, &o);
        if (rc != 0) {
            free(o.srows);
            die("query", rc);
        }
        flush_remote_states(&o);
        print_stats_impl(c, "rows");
        return 0;
    }
    tsdb_group g = {0, 0, zone};
    bool grouped = false;
    if (npos > 4) {
        if (!parse_group(pos[4], &g, &interval)) {
            fprintf(stderr, "tsdb: cannot parse group \"%s\"\n", pos[4]);
            return 1;
        }
        grouped = g.unit != 0;
    }
    if (strcmp(mode, "raw") == 0) {
        raw_out o = {.f = stdout, .db = db, .c = c, .series = id};
        rc = c ? tsdbc_query_values(c, id, start, end, &q, print_raw, &o)
               : tsdb_query_values(db, id, start, end, &q, print_raw, &o);
        if (rc != 0) {
            free(o.srows);
            die("query", rc);
        }
        flush_remote_states(&o);
        print_stats_impl(c, "rows");
        return 0;
    }
    if (strcmp(mode, "lttb") == 0) { /* the points that keep the shape, printed like raw */
        char *e = NULL;
        /* digits only: strtoull would take "-1" as the largest number */
        unsigned long long n = npos > 4 && pos[4][0] >= '0' && pos[4][0] <= '9' ? strtoull(pos[4], &e, 10) : 0;
        if (!e || *e || n < 3) {
            fprintf(stderr, "tsdb: lttb needs a number of points, at least 3\n");
            return 1;
        }
        raw_out o = {.f = stdout, .db = db, .c = c, .series = id};
        rc = c ? tsdbc_query_lttb_ex(c, id, start, end, (size_t)n, &q, print_raw, &o)
               : tsdb_query_lttb_ex(db, id, start, end, (size_t)n, &q, print_raw, &o);
        if (rc != 0) {
            free(o.srows);
            die("query", rc);
        }
        flush_remote_states(&o);
        print_stats_impl(c, "rows");
        return 0;
    }
    if (strcmp(mode, "twa") == 0)
        return query_twa(db, c, id, start, end, grouped ? &g : NULL, interval, &tw, &q);
    if (strcmp(mode, "first") == 0 || strcmp(mode, "last") == 0 || strcmp(mode, "delta") == 0 ||
        strcmp(mode, "ohlc") == 0) {
        tsdb_type t = TSDB_FLOAT32;
        rc = c ? tsdbc_series_type(c, id, &t) : tsdb_series_type(db, id, &t);
        if (rc)
            die(pos[0], rc);
        return query_first_last(db, c, id, t, start, end, grouped ? &g : NULL, interval, &q, mode);
    }
    /* the spread costs a second pass over the rows: asked for only by the modes that print it */
    static const char *const spread_modes[] = {"all", "range", "stddev", "stddev_pop", "stddev_samp",
                                               "var", "var_pop", "var_samp"};
    bool spread = false;
    for (size_t i = 0; i < sizeof spread_modes / sizeof *spread_modes; i++)
        spread = spread || strcmp(mode, spread_modes[i]) == 0;
    if (strcmp(mode, "stddev") == 0)
        mode = "stddev_pop";
    if (strcmp(mode, "var") == 0)
        mode = "var_pop";
    tsdb_spread_bucket *b = NULL;
    tsdb_bucket *pb = NULL;
    size_t nb = 0;
    if (spread) {
        if (c) {
            rc = grouped ? tsdbc_query_spread_group(c, id, start, end, &g, &q, &b, &nb)
                         : tsdbc_query_spread(c, id, start, end, interval, &q, &b, &nb);
        } else {
            rc = grouped ? tsdb_query_spread_group_local(db, id, start, end, &g, &q, &b, &nb)
                         : tsdb_query_spread(db, id, start, end, interval, &q, &b, &nb);
        }
    } else {
        if (c) {
            if (grouped)
                rc = tsdbc_query_group(c, id, start, end, &g, &q, &pb, &nb);
            else if (interval)
                rc = tsdbc_query_agg_ex(c, id, start, end, interval, &q, &pb, &nb);
            else
                rc = tsdbc_query_group(c, id, start, end, NULL, &q, &pb, &nb);
        } else {
            if (grouped)
                rc = tsdb_query_group_local(db, id, start, end, &g, &q, &pb, &nb);
            else if (interval)
                rc = tsdb_query_agg_ex(db, id, start, end, interval, &q, &pb, &nb);
            else
                rc = tsdb_query_group_ex(db, id, start, end, NULL, &q, &pb, &nb);
        }
        /* one loop below prints both */
        if (rc == 0 && (b = calloc(nb ? nb : 1, sizeof *b)) == NULL)
            rc = TSDB_ERR_NOMEM;
        for (size_t i = 0; rc == 0 && i < nb; i++)
            b[i].b = pb[i];
        free(pb);
    }
    if (rc)
        die("query", rc);
    tsdb_type type = TSDB_FLOAT32;
    rc = c ? tsdbc_series_type(c, id, &type) : tsdb_series_type(db, id, &type);
    if (rc)
        die(pos[0], rc);
    bool all = strcmp(mode, "all") == 0, ints = type == TSDB_INT64 || type == TSDB_BOOL || type == TSDB_COUNTER;
    if (all)
        printf("time\tcount\tsum\tmin\tmax\tavg\trange\tstddev_pop\tstddev_samp\n");
    char tb[40];
    for (size_t i = 0; i < nb; i++) {
        const tsdb_bucket *x = &b[i].b;
        const tsdb_spread_bucket *y = &b[i];
        format_time(x->start, tb, sizeof tb);
        char sum[32], mn[32], mx[32], rg[32], sp[32] = "";
        if (ints) { /* exact; the range of int64 values fits only in 64 unsigned bits */
            snprintf(sum, sizeof sum, "%" PRId64, x->isum);
            snprintf(mn, sizeof mn, "%" PRId64, x->imin);
            snprintf(mx, sizeof mx, "%" PRId64, x->imax);
            if (x->count)
                snprintf(rg, sizeof rg, "%" PRIu64, (uint64_t)x->imax - (uint64_t)x->imin);
            else
                snprintf(rg, sizeof rg, "%.17g", y->range);
        } else {
            snprintf(sum, sizeof sum, "%.17g", x->sum);
            snprintf(mn, sizeof mn, "%.17g", x->min);
            snprintf(mx, sizeof mx, "%.17g", x->max);
            snprintf(rg, sizeof rg, "%.17g", y->range);
        }
        if (strcmp(mode, "stddev_pop") == 0)
            snprintf(sp, sizeof sp, "%.9g", y->stddev_pop);
        else if (strcmp(mode, "stddev_samp") == 0)
            snprintf(sp, sizeof sp, "%.9g", y->stddev_samp);
        else if (strcmp(mode, "var_pop") == 0)
            snprintf(sp, sizeof sp, "%.9g", y->var_pop);
        else if (strcmp(mode, "var_samp") == 0)
            snprintf(sp, sizeof sp, "%.9g", y->var_samp);
        if (!x->count && !all) /* only nulls */
            snprintf(sum, sizeof sum, "\\N"), snprintf(mn, sizeof mn, "\\N"), snprintf(mx, sizeof mx, "\\N"),
                snprintf(rg, sizeof rg, "\\N"), snprintf(sp, sizeof sp, "\\N");
        if (all)
            printf("%s\t%" PRIu64 "\t%s\t%s\t%s\t%.9g\t%s\t%.9g\t%.9g\n", tb, x->count, sum, mn, mx,
                   tsdb_bucket_avg(x), rg, y->stddev_pop, y->stddev_samp);
        else if (strcmp(mode, "count") == 0)
            printf("%s\t%" PRIu64 "\n", tb, x->count);
        else if (strcmp(mode, "sum") == 0)
            printf("%s\t%s\n", tb, sum);
        else if (strcmp(mode, "min") == 0)
            printf("%s\t%s\n", tb, mn);
        else if (strcmp(mode, "max") == 0)
            printf("%s\t%s\n", tb, mx);
        else if (strcmp(mode, "avg") == 0)
            printf("%s\t%.9g\n", tb, tsdb_bucket_avg(x));
        else if (strcmp(mode, "range") == 0)
            printf("%s\t%s\n", tb, rg);
        else if (spread)
            printf("%s\t%s\n", tb, sp);
        else
            usage();
    }
    print_stats_impl(c, "buckets");
    free(b);
    return 0;
}

static int cmd_query(tsdb *db, int argc, char **argv) { return cmd_query_impl(db, NULL, argc, argv); }

/* -------------------------------------------------------------- inspection */

static void print_part(void *ctx, const tsdb_part_info *p)
{
    (void)ctx;
    char a[40], b[40], s[40];
    format_time(p->min_ts, a, sizeof a);
    format_time(p->max_ts, b, sizeof b);
    format_time(p->start_ms, s, sizeof s);
    /* the class: partitions of 1, 7, 28 or 364 base partitions (tsdb_options.partition_classes) */
    printf("%-40s class %d from %s level %-3u %12" PRIu64 " rows %12" PRIu64 " bytes %8" PRIu64
           " granules  %s .. %s\n",
           p->name, p->cls, s, p->level, p->rows, p->bytes, p->granules, a, b);
}

static void human(double bytes, char *buf, size_t len)
{
    const char *u[] = {"B", "KiB", "MiB", "GiB", "TiB"};
    int i = 0;
    while (bytes >= 1024 && i < 4) {
        bytes /= 1024;
        i++;
    }
    snprintf(buf, len, "%.2f %s", bytes, u[i]);
}

static bool parse_lossy_spec(const char *s, tsdb_lossy *out)
{
    memset(out, 0, sizeof *out);
    out->from_ts = TSDB_LOSSY_TS_ALL;
    if (strcmp(s, "none") == 0 || strcmp(s, "off") == 0) {
        out->mode = TSDB_LOSSY_NONE;
        return true;
    }
    char *ep = NULL;
    if (strncmp(s, "step10:", 7) == 0) {
        long v = strtol(s + 7, &ep, 10);
        if (!ep || *ep != '\0' || s[7] == '\0' || v < -100 || v > 100)
            return false;
        out->mode = TSDB_LOSSY_STEP10;
        out->exp = (int32_t)v;
        return true;
    }
    if (strncmp(s, "step2:", 6) == 0) {
        long v = strtol(s + 6, &ep, 10);
        if (!ep || *ep != '\0' || s[6] == '\0' || v < -100 || v > 100)
            return false;
        out->mode = TSDB_LOSSY_STEP2;
        out->exp = (int32_t)v;
        return true;
    }
    if (strncmp(s, "mantissa:", 9) == 0) {
        long v = strtol(s + 9, &ep, 10);
        if (!ep || *ep != '\0' || s[9] == '\0' || v < 1 || v > 64)
            return false;
        out->mode = TSDB_LOSSY_MANTISSA;
        out->exp = (int32_t)v;
        return true;
    }
    if (strncmp(s, "bound:", 6) == 0) {
        double v = strtod(s + 6, &ep);
        if (!ep || *ep != '\0' || s[6] == '\0' || !isfinite(v) || !(v > 0.0))
            return false;
        out->mode = TSDB_LOSSY_BOUND;
        out->band = v;
        return true;
    }
    if (strncmp(s, "deadband:", 9) == 0 || strncmp(s, "swingdoor:", 10) == 0) {
        bool is_db = s[0] == 'd';
        const char *p = s + (is_db ? 9 : 10);
        if (*p == '\0')
            return false;
        const char *colon = strchr(p, ':');
        char ebuf[128];
        if (colon) {
            size_t el = (size_t)(colon - p);
            if (el == 0 || el >= sizeof ebuf)
                return false;
            memcpy(ebuf, p, el);
            ebuf[el] = '\0';
        } else {
            snprintf(ebuf, sizeof ebuf, "%s", p);
        }
        double v = strtod(ebuf, &ep);
        if (!ep || *ep != '\0' || !isfinite(v) || !(v >= 0.0))
            return false;
        if (v == 0.0)
            v = 0.0; /* normalize -0.0 to +0.0 */
        int64_t mg = 0;
        if (colon) {
            const char *gs = colon + 1;
            if (*gs == '\0')
                return false;
            if (strcmp(gs, "0") == 0)
                mg = 0;
            else if (!parse_interval(gs, &mg) || mg < 0)
                return false;
        }
        out->mode = is_db ? TSDB_LOSSY_DEADBAND : TSDB_LOSSY_SWINGDOOR;
        out->band = v;
        out->max_gap_ms = mg;
        return true;
    }
    return false;
}

static void format_lossy_spec(const tsdb_lossy *l, char *buf, size_t cap)
{
    switch (l->mode) {
    case TSDB_LOSSY_NONE: snprintf(buf, cap, "none (lossless)"); break;
    case TSDB_LOSSY_STEP10:
        snprintf(buf, cap, "step10:%d (abs <= %.6g)", l->exp, 0.5 * pow(10.0, -(double)l->exp));
        break;
    case TSDB_LOSSY_STEP2:
        snprintf(buf, cap, "step2:%d (abs <= %.6g)", l->exp, 0.5 * ldexp(1.0, -l->exp));
        break;
    case TSDB_LOSSY_MANTISSA:
        snprintf(buf, cap, "mantissa:%d (rel <= %.6g)", l->exp, ldexp(1.0, -(l->exp + 1)));
        break;
    case TSDB_LOSSY_BOUND: snprintf(buf, cap, "bound:%.6g (abs <= %.6g)", l->band, l->band); break;
    case TSDB_LOSSY_DEADBAND:
        if (l->max_gap_ms > 0)
            snprintf(buf, cap, "deadband:%.6g:%" PRId64 "ms (declared filter, ±%.6g, max gap %" PRId64 "ms)", l->band,
                     l->max_gap_ms, l->band, l->max_gap_ms);
        else
            snprintf(buf, cap, "deadband:%.6g (declared filter, ±%.6g)", l->band, l->band);
        break;
    case TSDB_LOSSY_SWINGDOOR:
        if (l->max_gap_ms > 0)
            snprintf(buf, cap, "swingdoor:%.6g:%" PRId64 "ms (declared filter, ±%.6g, max gap %" PRId64 "ms)", l->band,
                     l->max_gap_ms, l->band, l->max_gap_ms);
        else
            snprintf(buf, cap, "swingdoor:%.6g (declared filter, ±%.6g)", l->band, l->band);
        break;
    default: snprintf(buf, cap, "unknown(%d)", (int)l->mode); break;
    }
}

/* One line of `tsdb DIR series`; the ids come from tsdb_series_foreach, which does not assume they are dense. */
static int print_series(void *ctx, tsdb_sid id)
{
    tsdb *db = ctx;
    tsdb_type t = TSDB_FLOAT32;
    tsdb_series_type(db, id, &t);
    put_name(stdout, tsdb_series_name(db, id));
    printf("\t%s\t", type_names[t]);
    put_name(stdout, tsdb_series_path(db, id));
    int c = 0;
    tsdb_series_class(db, id, &c);
    printf("\tclass %d\n", c);
    return 0;
}

/* Run as root on a directory that another user owns (`sudo tsdb /var/lib/tsdb ...`), the CLI becomes that user and
 * group for good before it opens anything there. Whoever owns the directory (the service account, or whoever took
 * it over) can put symbolic links in it, and root would follow them: USERS, MANIFEST, the WAL, VOLUMES and the rest
 * would create, overwrite, chown or chmod files anywhere (secrel cli #1). As the owner, the CLI can do only what the
 * owner can, and what it makes belongs to the owner, as when tsdbd makes it. A directory that does not exist yet
 * counts as its nearest existing parent's (a new database, an import built beside it). A directory of root's: root
 * stays root (nothing to drop to). Exits when the change does not take, or root could come back. */
/* Walk `dir` top-down component-by-component with lstat() so an intermediate non-root symlink
 * cannot redirect privilege checks to a root-owned target. The deepest component whose owner is not root's decides
 * (a non-root user's symlink ends the walk with its owner), so a database directory below another user's parent is
 * the database owner's, not the parent's. */
static void drop_root_probe(const char *dir, uid_t *uid_out, gid_t *gid_out, char *who, size_t who_cap)
{
    *uid_out = 0;
    *gid_out = 0;
    who[0] = '\0';
    if (!dir || !*dir || strlen(dir) >= PATH_MAX)
        die(dir ? dir : "", TSDB_ERR_INVALID);

    char p[PATH_MAX];
    snprintf(p, sizeof p, "%s", dir);
    size_t pl = strlen(p);
    while (pl > 1 && p[pl - 1] == '/')
        p[--pl] = '\0';

    char cur[PATH_MAX];
    size_t cur_len = 0;
    const char *s = p;
    /* Inside a rootless user namespace (e.g. `podman unshare`), host-root system directories such as / and /tmp
     * appear owned by overflowuid (65534) rather than 0. Treat the owner of "/" as a trusted system owner alongside
     * uid 0 (on a normal host, "/" is uid 0 so only uid 0 is trusted). */
    uid_t root_uid = 0;
    struct stat st, root_st;
    if (lstat("/", &root_st) == 0)
        root_uid = root_st.st_uid;
#define IS_SYS_UID(u) ((u) == 0 || (root_uid != 0 && (u) == root_uid))

    if (s[0] == '/') {
        cur[0] = '/';
        cur[1] = '\0';
        cur_len = 1;
        while (*s == '/')
            s++;
    } else {
        if (lstat(".", &st) != 0) {
            fprintf(stderr, "tsdb: .: %s\n", strerror(errno));
            exit(1);
        }
        if (!IS_SYS_UID(st.st_uid)) {
            *uid_out = st.st_uid;
            *gid_out = st.st_gid;
            snprintf(who, who_cap, ".");
        }
    }

    while (*s) {
        const char *slash = strchr(s, '/');
        size_t clen = slash ? (size_t)(slash - s) : strlen(s);
        if (clen > 0) {
            size_t need = cur_len + (cur_len > 1 || (cur_len == 1 && cur[0] != '/') ? 1 : 0) + clen;
            if (need >= sizeof cur)
                die(dir, TSDB_ERR_INVALID);
            if (cur_len > 0 && cur[cur_len - 1] != '/')
                cur[cur_len++] = '/';
            memcpy(cur + cur_len, s, clen);
            cur_len += clen;
            cur[cur_len] = '\0';

            if (lstat(cur, &st) != 0) {
                if (errno == ENOENT)
                    break;
                fprintf(stderr, "tsdb: %s: %s\n", cur, strerror(errno));
                exit(1);
            }
            if (!IS_SYS_UID(st.st_uid)) {
                *uid_out = st.st_uid;
                *gid_out = st.st_gid;
                snprintf(who, who_cap, "%s", cur);
                /* its owner chose where the rest of the path leads: a link ends the walk, a directory does not
                 * (the deepest component that is not root's wins: the database's own owner, not a parent's) */
                if (S_ISLNK(st.st_mode))
                    return;
            }
            if (S_ISLNK(st.st_mode)) {
                struct stat tst;
                if (stat(cur, &tst) != 0) {
                    if (errno == ENOENT)
                        break;
                    fprintf(stderr, "tsdb: %s: %s\n", cur, strerror(errno));
                    exit(1);
                }
                if (!IS_SYS_UID(tst.st_uid)) {
                    *uid_out = tst.st_uid;
                    *gid_out = tst.st_gid;
                    snprintf(who, who_cap, "%s", cur);
                }
            }
        }
        if (!slash)
            break;
        s = slash + 1;
        while (*s == '/')
            s++;
    }
#undef IS_SYS_UID
}

static void drop_root_multi(const char *const *paths, int npaths)
{
    if (geteuid() != 0 || npaths <= 0)
        return;
    uid_t target_uid = 0;
    gid_t target_gid = 0;
    char target_who[PATH_MAX] = "";
    int have_nonroot = 0;
    int have_root = 0;
    for (int i = 0; i < npaths; i++) {
        uid_t u = 0;
        gid_t g = 0;
        char w[PATH_MAX];
        drop_root_probe(paths[i], &u, &g, w, sizeof w);
        if (u == 0) {
            have_root = 1;
        } else if (!have_nonroot) {
            have_nonroot = 1;
            target_uid = u;
            target_gid = g;
            snprintf(target_who, sizeof target_who, "%s", w);
        } else if (u != target_uid || g != target_gid) {
            fprintf(stderr,
                    "tsdb: refusing mixed-owner paths as root (%s belongs to uid %u, %s belongs to uid %u); "
                    "run separately per owner\n",
                    target_who, (unsigned)target_uid, w, (unsigned)u);
            exit(1);
        }
    }
    if (!have_nonroot)
        return;
    if (have_root) {
        fprintf(stderr,
                "tsdb: refusing mixed root-owned and non-root (%s, uid %u) paths in one invocation; "
                "run separately\n",
                target_who, (unsigned)target_uid);
        exit(1);
    }
    const struct passwd *pw = getpwuid(target_uid);
    char name[64];
    snprintf(name, sizeof name, "%s", pw && pw->pw_name ? pw->pw_name : "no name");
    if (setgroups(1, &target_gid) != 0 || setgid(target_gid) != 0 || setuid(target_uid) != 0 ||
        getuid() != target_uid || geteuid() != target_uid || getgid() != target_gid || getegid() != target_gid ||
        setuid(0) == 0 || seteuid(0) == 0) {
        fprintf(stderr, "tsdb: %s belongs to uid %u (%s): running as root, this must become that user and cannot "
                        "(%s); refused\n", target_who, (unsigned)target_uid, name, strerror(errno));
        exit(1);
    }
    fprintf(stderr, "tsdb: running as uid %u (%s), gid %u, the owner of %s, not as root\n", (unsigned)target_uid, name,
            (unsigned)target_gid, target_who);
}

static void drop_root(const char *dir)
{
    drop_root_multi(&dir, 1);
}

/* `tsdb DIR stats`: the rows and parts as stored, and where the bytes go. The sweeper counts what the granule
 * indexes say (docs/design-stats.md): logical bytes are rows x (8 + the series' value width), exact; the 12 bytes a
 * row of a Float32 series takes is no longer assumed for every type. */
static int cmd_stats(tsdb *db)
{
    tsdb_stats st;
    tsdb_get_stats(db, &st);
    int rc = tsdb_stats_settle(db, 600000);
    if (rc)
        die("stats", rc);
    tsdb_volume_stats tot;
    memset(&tot, 0, sizeof tot);
    for (uint32_t i = 0; i < tsdb_volume_count(db); i++) {
        tsdb_volume_stats v;
        if (tsdb_get_volume_stats(db, i, &v) != 0)
            continue;
        tot.logical_bytes += v.logical_bytes;
        tot.ts_bytes += v.ts_bytes;
        tot.value_bytes += v.value_bytes;
        tot.index_bytes += v.index_bytes;
        tot.other_bytes += v.other_bytes;
    }
    char sz[32], raw[32], ts[32], va[32], ix[32], ot[32];
    human((double)st.bytes, sz, sizeof sz);
    human((double)tot.logical_bytes, raw, sizeof raw);
    human((double)tot.ts_bytes, ts, sizeof ts);
    human((double)tot.value_bytes, va, sizeof va);
    human((double)tot.index_bytes, ix, sizeof ix);
    human((double)tot.other_bytes, ot, sizeof ot);
    printf("series      %" PRIu64 "\nrows        %" PRIu64 "\nparts       %" PRIu64 "\npartitions  %" PRIu64
           "\non disk     %s (%.3f bytes/row)\nuncompressed %s (8 bytes of time + the value, by type)\n"
           "ratio       %.1fx\n",
           tsdb_series_count(db), st.rows, st.parts, st.partitions, sz,
           st.rows ? (double)st.bytes / (double)st.rows : 0.0, raw,
           st.bytes ? (double)tot.logical_bytes / (double)st.bytes : 0.0);
    printf("  timestamps %s (%.2f bits/row)\n  values     %s (%.2f bits/row)\n  index      %s\n  other      %s\n"
           "simd        %s\n",
           ts, st.rows ? 8.0 * (double)tot.ts_bytes / (double)st.rows : 0.0, va,
           st.rows ? 8.0 * (double)tot.value_bytes / (double)st.rows : 0.0, ix, ot, tsdb_simd_level());
    return 0;
}

/* One line of `stats series`, from a local or a remote record. */
static void print_series_stat(const char *name, const tsdb_series_stat *s)
{
    char a[40] = "-", b[40] = "-", lw[40] = "-";
    if (s->status != 0)
        die(name, s->status);
    if (!(s->flags & TSDB_SSTAT_NO_RANGE)) {
        format_time(s->first_ts, a, sizeof a);
        format_time(s->last_ts, b, sizeof b);
    }
    if (s->last_write_ms)
        format_time(s->last_write_ms, lw, sizeof lw);
    put_name(stdout, name);
    printf("\t%s\tclass %d\t%" PRIu64 " rows (%" PRIu64 " in memtables, %" PRIu64 " nulls)\t%" PRIu64
           " bytes (%" PRIu64 " ts, %" PRIu64 " values, %" PRIu64 " index, %" PRIu64 " tombstones)\t%" PRIu64
           " parts, %" PRIu64 " partitions, %" PRIu64 " granules (%" PRIu64 " full)\t%s .. %s\twritten %s\n",
           type_names[s->type], s->cls, s->rows, s->memtable_rows, s->nulls,
           s->ts_bytes + s->value_bytes + s->index_bytes + s->tomb_bytes, s->ts_bytes, s->value_bytes,
           s->index_bytes, s->tomb_bytes, s->parts, s->partitions, s->granules, s->full_granules, a, b, lw);
}

/* `tsdb DIR stats series NAME...`: one line per series, from the granule index (rows and bytes as stored, which
 * include rows a newer write or a tombstone hides until a merge removes them). */
static int cmd_stats_series(tsdb *db, int n, char **names)
{
    if (n < 1)
        usage();
    tsdb_sid *ids = malloc((size_t)n * sizeof *ids);
    tsdb_series_stat *out = malloc((size_t)n * sizeof *out);
    if (!ids || !out)
        die("stats series", TSDB_ERR_NOMEM);
    for (int i = 0; i < n; i++) {
        int rc = tsdb_series_lookup(db, names[i], &ids[i]);
        if (rc)
            die(names[i], rc);
    }
    size_t done = 0;
    while (done < (size_t)n) {
        size_t d = 0, chunk = (size_t)n - done;
        int rc = tsdb_series_stats(db, ids + done, chunk > 65536 ? 65536 : chunk, 0, out + done, &d);
        if (rc)
            die("stats series", rc);
        done += d;
    }
    for (int i = 0; i < n; i++)
        print_series_stat(names[i], &out[i]);
    free(ids);
    free(out);
    return 0;
}

/* "20", "64G", "512M": a byte count with an optional binary suffix */
static bool parse_bytes(const char *s, uint64_t *out)
{
    char *end;
    errno = 0;
    unsigned long long v = strtoull(s, &end, 10);
    if (errno || end == s || !v)
        return false;
    int shift = 0;
    if (*end == 'K' || *end == 'k')
        shift = 10, end++;
    else if (*end == 'M' || *end == 'm')
        shift = 20, end++;
    else if (*end == 'G' || *end == 'g')
        shift = 30, end++;
    else if (*end == 'T' || *end == 't')
        shift = 40, end++;
    if (*end || v > (UINT64_MAX >> shift))
        return false;
    *out = (uint64_t)v << shift;
    return true;
}

static const char *slot_state_name(uint32_t st)
{
    switch (st) {
    case TSDB_FEED_SLOT_ACTIVE: return "active";
    case TSDB_FEED_SLOT_RESYNCING: return "resyncing";
    case TSDB_FEED_SLOT_INVALID: return "invalid";
    case TSDB_FEED_SLOT_CREATING: return "creating";
    default: return "unknown";
    }
}

static const char *slot_inv_name(uint32_t r)
{
    switch (r) {
    case TSDB_FEED_SLOT_INV_AGE: return "age";
    case TSDB_FEED_SLOT_INV_BYTES: return "bytes";
    case TSDB_FEED_SLOT_INV_FREE: return "free";
    default: return "none";
    }
}

static int cmd_feed_slot(tsdb *db, int argc, char **argv)
{
    if (argc < 1)
        usage();
    const char *sub = argv[0];
    int rc;
    if (strcmp(sub, "list") == 0 && argc == 1) {
        tsdb_feed_slot_info *list = NULL;
        size_t n = 0;
        if ((rc = tsdb_feed_slot_list(db, &list, &n)) != 0)
            die("feed slot list", rc);
        for (size_t i = 0; i < n; i++) {
            const tsdb_feed_slot_info *s = &list[i];
            printf("%s\tid=%" PRIu64 "\towner=%s\tstate=%s", s->name, s->slot_id, s->owner[0] ? s->owner : "-",
                   slot_state_name(s->state));
            if (s->state == TSDB_FEED_SLOT_INVALID)
                printf("(%s)", slot_inv_name(s->inv_reason));
            printf("\tmax_age=%" PRId64 "s\tmax_bytes=%" PRIu64 "\tvols=%s\n", s->max_age_s, s->max_bytes,
                   (s->flags & TSDB_FEED_SLOT_ALL_VOLUMES) ? "all" : "explicit");
            for (size_t k = 0; k < s->nvols; k++) {
                const tsdb_feed_slot_vol_info *v = &s->vols[k];
                printf("  vol=%u\tstate=%s", v->volume, slot_state_name(v->state));
                if (v->state == TSDB_FEED_SLOT_INVALID)
                    printf("(%s)", slot_inv_name(v->inv_reason));
                printf("\tfeed_id=%016" PRIx64 "\tevent=%" PRIu64 "\tcheck=%08x\tlag=%" PRIu64
                       " (%.3fs)\theld=%" PRIu64 "\n",
                       v->feed_id, v->event, v->check, v->lag_events, (double)v->lag_ms / 1000.0, v->held_bytes);
            }
        }
        tsdb_feed_slot_list_free(list, n);
        return 0;
    }
    if ((strcmp(sub, "add") == 0 || strcmp(sub, "reset") == 0) && argc >= 2) {
        tsdb_feed_slot_spec sp = {.name = argv[1]};
        uint32_t flags = strcmp(sub, "reset") == 0 ? TSDB_FEED_SLOT_RESET : 0;
        uint32_t vols[256];
        size_t nvols = 0;
        for (int i = 2; i < argc; i++) {
            int64_t ms;
            if (strcmp(argv[i], "--owner") == 0 && i + 1 < argc) {
                sp.owner = argv[++i];
            } else if (strcmp(argv[i], "--max-age") == 0 && i + 1 < argc) {
                if (!parse_interval(argv[++i], &ms) || ms < 1000)
                    usage();
                sp.max_age_s = ms / 1000;
            } else if (strcmp(argv[i], "--max-bytes") == 0 && i + 1 < argc) {
                if (!parse_bytes(argv[++i], &sp.max_bytes))
                    usage();
            } else if (strcmp(argv[i], "--volume") == 0 && i + 1 < argc) {
                if (nvols >= 256)
                    usage();
                const char *vs = argv[++i];
                char *end = NULL;
                errno = 0;
                unsigned long vv = strtoul(vs, &end, 10);
                if (!vs[0] || !end || *end || errno == ERANGE || vv > UINT32_MAX)
                    usage();
                vols[nvols++] = (uint32_t)vv;
            } else if (strcmp(argv[i], "--reset") == 0) {
                flags |= TSDB_FEED_SLOT_RESET;
            } else {
                usage();
            }
        }
        if (nvols > 0) {
            sp.volumes = vols;
            sp.nvolumes = nvols;
        } else {
            flags |= TSDB_FEED_SLOT_ALL_VOLUMES;
        }
        tsdb_feed_cursor start[64];
        size_t nout = 0;
        if ((rc = tsdb_feed_slot_create(db, &sp, flags, start, 64, &nout)) != 0)
            die("feed slot add", rc);
        for (size_t i = 0; i < nout && i < 64; i++)
            printf("vol=%u\tfeed_id=%016" PRIx64 "\tevent=%" PRIu64 "\tcheck=%08x\n", start[i].volume, start[i].feed_id,
                   start[i].event, start[i].check);
        return 0;
    }
    if (strcmp(sub, "drop") == 0 && argc == 2) {
        if ((rc = tsdb_feed_slot_drop(db, argv[1])) != 0)
            die("feed slot drop", rc);
        return 0;
    }
    if (strcmp(sub, "advance") == 0 && argc >= 3) {
        const char *name = argv[1];
        uint32_t flags = 0;
        tsdb_feed_cursor cur[64];
        size_t nc = 0;
        for (int i = 2; i < argc; i++) {
            if (strcmp(argv[i], "--resynced") == 0) {
                flags |= TSDB_FEED_SLOT_RESYNCED;
            } else if (nc < 64) {
                unsigned vol = 0, chk = 0;
                unsigned long long fid = 0, ev = 0;
                if (sscanf(argv[i], "%u:%llx:%llu:%x", &vol, &fid, &ev, &chk) != 4)
                    usage();
                cur[nc++] = (tsdb_feed_cursor){.feed_id = fid, .event = ev, .check = chk, .volume = vol};
            } else {
                usage();
            }
        }
        if (nc == 0)
            usage();
        if ((rc = tsdb_feed_slot_advance(db, name, cur, nc, flags)) != 0)
            die("feed slot advance", rc);
        return 0;
    }
    usage();
    return 1;
}

/* tsdb DIR feed enable|disable|info|new-id|slot (src/feed.h): the writer open the verb needs fails with
 * TSDB_ERR_LOCKED beside tsdbd, which is the "refused beside a running writer" of design 2.13 */
static int cmd_feed(tsdb *db, int argc, char **argv)
{
    if (argc < 1)
        usage();
    const char *verb = argv[0];
    int rc;
    if (strcmp(verb, "slot") == 0)
        return cmd_feed_slot(db, argc - 1, argv + 1);
    if (strcmp(verb, "enable") == 0) {
        tsdb_feed_options fo;
        memset(&fo, 0, sizeof fo);
        for (int i = 1; i < argc; i++) {
            int64_t ms;
            uint64_t n;
            if (strcmp(argv[i], "--retention") == 0 && i + 1 < argc) {
                if (!parse_interval(argv[++i], &ms) || ms < 1000 || ms / 1000 > UINT32_MAX)
                    usage();
                fo.retention_s = (uint32_t)(ms / 1000);
            } else if (strcmp(argv[i], "--max-bytes") == 0 && i + 1 < argc) {
                if (!parse_bytes(argv[++i], &fo.max_bytes))
                    usage();
            } else if (strcmp(argv[i], "--min-free-pct") == 0 && i + 1 < argc) {
                if (!parse_bytes(argv[++i], &n) || n > 90)
                    usage();
                fo.min_free_pct = (uint32_t)n;
            } else {
                usage();
            }
        }
        if ((rc = tsdb_feed_enable(db, &fo)) != 0)
            die("feed enable", rc);
    } else if (strcmp(verb, "disable") == 0 && argc == 1) {
        if ((rc = tsdb_feed_disable(db)) != 0)
            die("feed disable", rc);
    } else if (strcmp(verb, "new-id") == 0 && argc == 1) {
        if ((rc = tsdb_feed_new_id(db)) != 0)
            die("feed new-id", rc);
    } else if (strcmp(verb, "info") != 0 || argc != 1) {
        usage();
    }
    for (uint32_t v = 0; v < tsdb_volume_count(db); v++) {
        tsdb_feed_info fi;
        if ((rc = tsdb_feed_info_get(db, v, &fi)) != 0)
            die("feed info", rc);
        if (!fi.on) {
            printf("%u\t%s\toff\n", v, tsdb_volume_path(db, v));
            continue;
        }
        printf("%u\t%s\ton\tfeed_id %016" PRIx64 "\tretention %us\tmax_bytes %" PRIu64 "\tmin_free %u%%\t"
               "floor %" PRIu64 "\tkept %" PRIu64 " segments, %" PRIu64 " bytes\n",
               v, tsdb_volume_path(db, v), fi.feed_id, fi.retention_s, fi.max_bytes, fi.min_free_pct,
               fi.floor_event, fi.retained_segments, fi.retained_bytes);
    }
    return 0;
}

/* The tenant list of `stats tenants`: the PREFIX arguments and the lines of --tenants FILE. The strings live until
 * the process ends (tsdb_options.tenants copies them at the open, the printing reads the list back from the handle). */
static const char **tenant_list;
static size_t tenant_n;
static bool tenant_volumes;

static void tenant_add(const char *p)
{
    const char **n = realloc(tenant_list, (tenant_n + 1) * sizeof *n);
    char *c = strdup(p);
    if (!n || !c)
        die("stats tenants", TSDB_ERR_NOMEM);
    tenant_list = n;
    tenant_list[tenant_n++] = c;
}

static void tenant_file(const char *path)
{
    FILE *f = fopen(path, "r");
    if (!f) {
        fprintf(stderr, "tsdb: %s: %s\n", path, strerror(errno));
        exit(1);
    }
    char line[4096];
    while (fgets(line, sizeof line, f)) {
        size_t n = strlen(line);
        if (n && line[n - 1] != '\n' && !feof(f)) {
            fprintf(stderr, "tsdb: %s: a line longer than %zu bytes\n", path, sizeof line - 1);
            exit(1);
        }
        while (n && (line[n - 1] == '\n' || line[n - 1] == '\r'))
            line[--n] = 0;
        if (n && line[0] != '#')
            tenant_add(line);
    }
    fclose(f);
}

/* argv[4..): before the open, which needs the list */
static void tenant_args(int argc, char **argv)
{
    for (int i = 4; i < argc; i++) {
        if (strcmp(argv[i], "--volumes") == 0)
            tenant_volumes = true;
        else if (strcmp(argv[i], "--tenants") == 0 && i + 1 < argc)
            tenant_file(argv[++i]);
        else if (argv[i][0] == '-' && argv[i][1] == '-')
            usage();
        else if (argv[i][0] == 0)
            usage();
        else
            tenant_add(argv[i]);
    }
}

static void print_tenant(const char *label, const tsdb_tenant_stats *t, const char *where)
{
    char lg[32], ph[32], rs[32];
    human((double)t->logical_bytes, lg, sizeof lg);
    human((double)(t->ts_bytes + t->value_bytes + t->index_bytes), ph, sizeof ph);
    human((double)t->resident_bytes, rs, sizeof rs);
    put_name(stdout, label);
    printf("\t%s\t%" PRIu64 " series\t%" PRIu64 " rows (%" PRIu64 " nulls)\t%s on disk (%s uncompressed)\t%" PRIu64
           " granules\t%" PRIu64 " active series (last hour)\t%s in the page cache (sampled)\n",
           where, t->series, t->rows, t->nulls, ph, lg, t->granules, t->active_series_prev, rs);
}

/* `tsdb DIR stats tenants`: one line per prefix of the list, then "(none)". The CLI runs the sweep itself first (the
 * numbers a running tsdbd keeps are in its process), so it takes as long as the index walk of every part. */
static int cmd_stats_tenants(tsdb *db)
{
    int rc = tsdb_stats_settle(db, 600000);
    if (rc)
        die("stats tenants", rc);
    uint32_t nv = tsdb_volume_count(db);
    for (size_t i = 0;; i++) {
        char pf[1024];
        int n = tsdb_tenant_prefix(db, i, pf, sizeof pf);
        if (n == TSDB_ERR_NOTFOUND)
            break;
        if (n < 0)
            die("stats tenants", n);
        for (uint32_t v = tenant_volumes ? 0 : TSDB_TENANT_VOLUME_SUM;; v++) {
            tsdb_tenant_stats t;
            char where[32] = "all";
            uint32_t vol = tenant_volumes ? v : TSDB_TENANT_VOLUME_SUM;
            if (tenant_volumes)
                snprintf(where, sizeof where, "volume %u", v);
            if ((rc = tsdb_tenant_stats_get(db, pf, vol, &t)) != 0)
                die("stats tenants", rc);
            print_tenant(pf, &t, where);
            if (t.flags & TSDB_TENANT_PARTIAL)
                fprintf(stderr, "tsdb: the numbers of %s are stale\n", pf);
            if (!tenant_volumes || v + 1 >= nv)
                break;
        }
    }
    for (uint32_t v = tenant_volumes ? 0 : TSDB_TENANT_VOLUME_SUM;; v++) {
        tsdb_tenant_stats t;
        char where[32] = "all";
        uint32_t vol = tenant_volumes ? v : TSDB_TENANT_VOLUME_SUM;
        if (tenant_volumes)
            snprintf(where, sizeof where, "volume %u", v);
        if ((rc = tsdb_tenant_stats_get(db, NULL, vol, &t)) != 0)
            die("stats tenants", rc);
        print_tenant("(none)", &t, where);
        if (!tenant_volumes || v + 1 >= nv)
            break;
    }
    return 0;
}

/* `tsdb DIR stats hot [reads|writes|bytes] [-k N]` */
static int cmd_stats_hot(tsdb *db, int argc, char **argv)
{
    int kind = TSDB_HOT_BYTES_PER_ROW;
    size_t k = 20;
    for (int i = 0; i < argc; i++) {
        if (strcmp(argv[i], "reads") == 0)
            kind = TSDB_HOT_READS;
        else if (strcmp(argv[i], "writes") == 0)
            kind = TSDB_HOT_WRITES;
        else if (strcmp(argv[i], "bytes") == 0)
            kind = TSDB_HOT_BYTES_PER_ROW;
        else if (strcmp(argv[i], "-k") == 0 && i + 1 < argc) {
            char *end;
            long v = strtol(argv[++i], &end, 10);
            if (*end || v < 1 || v > 256)
                usage();
            k = (size_t)v;
        } else {
            usage();
        }
    }
    int rc = tsdb_stats_settle(db, 600000);
    if (rc)
        die("stats hot", rc);
    tsdb_hot hot[256];
    size_t n = 0;
    uint64_t thr = 0;
    if ((rc = tsdb_hot_series(db, kind, hot, k, &n, &thr)) != 0)
        die("stats hot", rc);
    for (size_t i = 0; i < n; i++) {
        const char *name = tsdb_series_name(db, hot[i].id);
        put_name(stdout, name ? name : "?");
        if (kind == TSDB_HOT_BYTES_PER_ROW)
            printf("\t%.3f bytes/row\n", (double)hot[i].estimate / 1000.0);
        else
            printf("\t%" PRIu64 " (+- %" PRIu64 ")\n", hot[i].estimate, hot[i].error);
    }
    return 0;
}

/* `tsdb stats series|tenants|hot ... --server HOST:PORT [--login NAME [--login-password-file F]]`: the same numbers
 * from a running tsdbd (protocol 15), as the user who logs in, so a tenant admin needs no shell on the server. What
 * the user may not see is refused or left out by the server: the "(none)" tenant, the threshold of a hot list and
 * the hot lists of tenants the user does not administer. A password is never an argument. */
static int stats_online(const char *server, const char *login, const char *pwfile, const char *what, int n,
                        char **a)
{
    bool volumes = false, caller = false, tenants = strcmp(what, "tenants") == 0, hotcmd = strcmp(what, "hot") == 0;
    int kind = TSDB_HOT_BYTES_PER_ROW, hot = 0;
    long k = 20;
    const char **names = calloc((size_t)(n > 0 ? n : 1), sizeof *names);
    int nn = 0;
    if (!names)
        die("stats", TSDB_ERR_NOMEM);
    for (int i = 0; i < n; i++) {
        char *end;
        if (tenants && strcmp(a[i], "--volumes") == 0) {
            volumes = true;
        } else if (tenants && strcmp(a[i], "--caller") == 0) {
            caller = true;
        } else if ((tenants && strcmp(a[i], "--hot") == 0) || (hotcmd && strcmp(a[i], "-k") == 0)) {
            if (i + 1 >= n)
                usage();
            k = strtol(a[++i], &end, 10);
            if (*end || k < 1 || k > 256)
                usage();
            hot = 1;
        } else if (hotcmd && strcmp(a[i], "reads") == 0) {
            kind = TSDB_HOT_READS;
        } else if (hotcmd && strcmp(a[i], "writes") == 0) {
            kind = TSDB_HOT_WRITES;
        } else if (hotcmd && strcmp(a[i], "bytes") == 0) {
            kind = TSDB_HOT_BYTES_PER_ROW;
        } else if ((a[i][0] == '-' && a[i][1] == '-') || hotcmd || !a[i][0]) {
            usage();
        } else {
            names[nn++] = a[i];
        }
    }
    if (strcmp(what, "series") == 0 && nn < 1)
        usage();
    tsdbc *c;
    int rc = cli_connect(server, login, pwfile, &c);
    if (rc)
        exit(rc);
    if (strcmp(what, "series") == 0) {
        tsdb_sid *ids = malloc((size_t)nn * sizeof *ids);
        tsdb_series_stat *out = malloc((size_t)nn * sizeof *out);
        if (!ids || !out)
            die("stats series", TSDB_ERR_NOMEM);
        for (int i = 0; i < nn; i++)
            if ((rc = tsdbc_series(c, names[i], 0, &ids[i])) != 0)
                die(names[i], rc);
        if ((rc = tsdbc_series_stats(c, ids, (size_t)nn, 0, out)) != 0)
            die("stats series", rc);
        for (int i = 0; i < nn; i++)
            print_series_stat(names[i], &out[i]);
        free(ids);
        free(out);
        tsdbc_close(c);
        free(names);
        return 0;
    }
    tsdbc_tenant_result r;
    int flags = (volumes ? TSDB_TSTATS_VOLUMES : 0) | (caller ? TSDB_TSTATS_CALLER : 0) |
                ((hot || hotcmd) ? TSDB_TSTATS_HOT : 0);
    if ((rc = tsdbc_tenant_stats(c, names, (size_t)nn, flags, (unsigned)k, &r)) != 0)
        die(what, rc);
    static const char *const kn[] = {"?", "reads", "writes", "bytes"};
    for (size_t i = 0; i < r.nrows; i++) {
        const tsdbc_tenant_row *t = &r.rows[i];
        char where[32] = "all";
        const char *label = t->prefix_len ? t->prefix : "(none)";
        if (t->volume != TSDB_TENANT_VOLUME_SUM)
            snprintf(where, sizeof where, "volume %u", t->volume);
        if (t->status != 0)
            die(label, t->status);
        if (tenants) {
            print_tenant(label, &t->st, where);
            if (t->st.flags & TSDB_TENANT_PARTIAL)
                fprintf(stderr, "tsdb: the numbers of %s are stale\n", label);
        }
        if (tenants && t->has_caller) {
            const tsdbc_tenant_caller *q = &t->caller;
            put_name(stdout, label);
            printf("\tcaller\t%" PRIu64 " queries, %" PRIu64 " inserts, %" PRIu64 " deletes, %" PRIu64 " admin, %" PRIu64
                   " other\t%" PRIu64 " rows decoded, %" PRIu64 " from statistics, %" PRIu64 " from memtables\t%" PRIu64
                   " rows inserted\t%" PRIu64 " denied requests, %" PRIu64 " denied series, %" PRIu64
                   " failed logins\n",
                   q->requests_query, q->requests_insert, q->requests_delete, q->requests_admin, q->requests_other,
                   q->rows_decoded, q->rows_from_stats, q->rows_from_memtable, q->inserted_rows, q->denied_requests,
                   q->denied_series, q->failed_logins);
        }
        for (size_t j = 0; j < t->nhot; j++) {
            const tsdbc_hot *h = &t->hot[j];
            if (hotcmd && (h->kind != (uint8_t)kind || h->id == 0))
                continue;
            if (hotcmd) {
                char nm[4096];
                if (tsdbc_series_name(c, h->id, nm, sizeof nm) != 0)
                    snprintf(nm, sizeof nm, "#%" PRIu64, h->id);
                put_name(stdout, nm);
            } else {
                put_name(stdout, label);
                printf("\thot %s\t", h->kind < 4 ? kn[h->kind] : "?");
                if (h->id == 0)
                    printf("threshold");
                else
                    printf("series %" PRIu64, h->id);
            }
            if (h->kind == TSDB_HOT_BYTES_PER_ROW)
                printf("\t%.3f bytes/row\n", (double)h->estimate / 1000.0);
            else
                printf("\t%" PRIu64 " (+- %" PRIu64 ")\n", h->estimate, h->error);
        }
    }
    tsdbc_tenant_result_free(&r);
    tsdbc_close(c);
    free(names);
    return 0;
}

/* `tsdb DIR latest NAME... [--with-nulls] [--end TIME]` (or `--server HOST:PORT`): tsdb_latest, one TSV line each. */
static int cmd_latest_impl(tsdb *db, tsdbc *c, int argc, char **argv)
{
    tsdb_latest_opts lo = {.end = TSDB_TS_MAX};
    const char **names = malloc((size_t)(argc > 0 ? argc : 1) * sizeof *names);
    int n = 0;
    if (!names)
        die("latest", TSDB_ERR_NOMEM);
    for (int i = 0; i < argc; i++) {
        if (strcmp(argv[i], "--with-nulls") == 0) {
            lo.with_nulls = 1;
        } else if (strcmp(argv[i], "--end") == 0 && i + 1 < argc) {
            if (!parse_time(argv[++i], &lo.end)) {
                fprintf(stderr, "tsdb: cannot parse --end \"%s\"\n", argv[i]);
                free(names);
                return 2;
            }
        } else {
            names[n++] = argv[i];
        }
    }
    if (n < 1 || n > (1 << 20))
        usage();
    tsdb_sid *ids = malloc((size_t)n * sizeof *ids);
    tsdb_latest_result *out = malloc((size_t)n * sizeof *out);
    if (!ids || !out)
        die("latest", TSDB_ERR_NOMEM);
    for (int i = 0; i < n; i++) {
        int rc = c ? tsdbc_series(c, names[i], 0, &ids[i]) : tsdb_series_lookup(db, names[i], &ids[i]);
        if (rc)
            die(names[i], rc);
    }
    int rc = c ? tsdbc_latest(c, ids, (size_t)n, &lo, out) : tsdb_latest(db, ids, (size_t)n, &lo, out);
    if (rc)
        die("latest", rc);
    for (int i = 0; i < n; i++) {
        const tsdb_latest_result *r = &out[i];
        char tb[40];
        if (r->status != 0)
            die(names[i], r->status);
        put_name(stdout, names[i]);
        if (r->kind == TSDB_LATEST_NONE) {
            fputs("\t\\N\t\\N\n", stdout);
            continue;
        }
        format_time(r->ts, tb, sizeof tb);
        printf("\t%s\t", tb);
        if (r->kind == TSDB_LATEST_NULL) {
            fputs("\\N\n", stdout);
            continue;
        }
        switch (r->type) {
        case TSDB_FLOAT32: printf("%.9g\n", (double)r->v.f32); break;
        case TSDB_FLOAT64: printf("%.17g\n", r->v.f64); break;
        case TSDB_INT64:
        case TSDB_COUNTER: printf("%" PRId64 "\n", r->v.i64); break;
        case TSDB_BOOL: printf("%s\n", r->v.b ? "true" : "false"); break;
        default: {
            const char *sn = NULL;
            char *sbuf = NULL;
            if (c) {
                sbuf = malloc(65536);
                if (!sbuf)
                    die("latest", TSDB_ERR_NOMEM);
                int src = tsdbc_state_name(c, ids[i], r->v.state, sbuf, 65536);
                if (src != 0 && src != TSDB_ERR_NOTFOUND)
                    die(names[i], src);
                if (src == 0)
                    sn = sbuf;
            } else {
                sn = tsdb_state_name(db, ids[i], r->v.state);
            }
            put_name(stdout, sn ? sn : "?");
            putchar('\n');
            free(sbuf);
        }
        }
    }
    tsdb_query_stats lst = {0};
    if (c) {
        int lrc = tsdbc_last_query_stats(c, &lst);
        if (lrc != 0)
            die("last_query_stats", lrc);
        print_lossy_notice(&lst);
    } else {
        tsdb_last_query_stats(&lst);
        print_lossy_notice(&lst);
    }
    free(names);
    free(ids);
    free(out);
    return 0;
}

static int cmd_latest(tsdb *db, int argc, char **argv) { return cmd_latest_impl(db, NULL, argc, argv); }

static int create_online(const char *server, const char *login, const char *pwfile, int n, char **a)
{
    const char *name = NULL, *path = NULL;
    int type = TSDB_FLOAT32;
    uint32_t sflags = 0;
    bool has_lossy = false;
    tsdb_lossy lcfg = {0};
    for (int i = 0; i < n; i++) {
        if (strcmp(a[i], "--type") == 0 && i + 1 < n) {
            if ((type = parse_type(a[++i])) < 0)
                usage();
        } else if (strcmp(a[i], "--unique-ts") == 0) {
            sflags |= TSDB_SERIES_UNIQUE_TS;
        } else if (strcmp(a[i], "--lossy") == 0 && i + 1 < n) {
            if (!parse_lossy_spec(a[++i], &lcfg))
                usage();
            has_lossy = true;
        } else if (!name) {
            name = a[i];
        } else if (!path) {
            path = a[i];
        } else {
            usage();
        }
    }
    if (!name)
        usage();
    tsdbc *c;
    int rc = cli_connect(server, login, pwfile, &c);
    if (rc)
        exit(rc);
    tsdb_sid id;
    rc = has_lossy ? tsdbc_series_create_lossy(c, name, (tsdb_type)type, path, sflags, &lcfg, &id)
                   : tsdbc_series_create_ex(c, name, (tsdb_type)type, path, sflags, &id);
    if (rc != 0)
        die(name, rc);
    printf("%" PRIu64 "\t", id);
    put_name(stdout, name);
    printf("\t%s\t", type_names[type]);
    put_name(stdout, path ? path : "");
    if (has_lossy && lcfg.mode != TSDB_LOSSY_NONE) {
        char lb[128];
        format_lossy_spec(&lcfg, lb, sizeof lb);
        printf("\t%s", lb);
    }
    putchar('\n');
    tsdbc_close(c);
    return 0;
}

static bool parse_lossy_selector(const char *s, uint32_t *kind, const char **pat)
{
    if (strcmp(s, "all") == 0) {
        *kind = TSDB_LOSSY_SEL_ALL;
        *pat = "";
        return true;
    }
    if (strncmp(s, "prefix:", 7) == 0) {
        *kind = TSDB_LOSSY_SEL_PREFIX;
        *pat = s + 7;
        return true;
    }
    if (strncmp(s, "name:", 5) == 0 && s[5]) {
        *kind = TSDB_LOSSY_SEL_NAME;
        *pat = s + 5;
        return true;
    }
    if (strncmp(s, "glob:", 5) == 0 && s[5]) {
        *kind = TSDB_LOSSY_SEL_GLOB;
        *pat = s + 5;
        return true;
    }
    return false;
}

static bool parse_lossy_volume(const char *s, uint32_t *vol)
{
    if (!s || !(s[0] >= '0' && s[0] <= '9')) {
        if (s && strcmp(s, "all") == 0) {
            *vol = TSDB_LOSSY_RULE_ALL_VOLUMES;
            return true;
        }
        return false;
    }
    char *end = NULL;
    errno = 0;
    unsigned long v = strtoul(s, &end, 10);
    if (errno || !end || end == s || *end != '\0' || v >= TSDB_LOSSY_RULE_ALL_VOLUMES)
        return false;
    *vol = (uint32_t)v;
    return true;
}

static void print_lossy_rule(const tsdb_lossy_rule *r)
{
    static const char *const skn[] = {"all", "prefix", "name", "glob"};
    const char *kn = r->sel_kind <= 3 ? skn[r->sel_kind] : "?";
    char lb[128], tb[40];
    format_lossy_spec(&r->cfg, lb, sizeof lb);
    if (r->cfg.from_ts == INT64_MIN)
        snprintf(tb, sizeof tb, "all");
    else
        format_time(r->cfg.from_ts, tb, sizeof tb);
    printf("%" PRIu64 "\tvol=%u\t", r->id, r->volume);
    if (r->sel_kind == TSDB_LOSSY_SEL_ALL)
        printf("all");
    else
        printf("%s:%s", kn, r->pattern);
    printf("\t%s\t%s\tfrom %s\tfirst_id=%u\n", lb,
           (r->flags & TSDB_LOSSY_RULE_EXISTING) ? "existing+future" : "future", tb, r->first_id);
}

static int lossy_rule_exec(tsdb *db, tsdbc *c, int n, char **a)
{
    if (n < 1)
        usage();
    const char *verb = a[0];
    int rc = 0;
    if (strcmp(verb, "add") == 0) {
        if (n < 3)
            usage();
        uint32_t sk = 0, vol = TSDB_LOSSY_RULE_ALL_VOLUMES, flags = 0;
        const char *pat = "";
        tsdb_lossy lcfg = {0};
        if (!parse_lossy_selector(a[1], &sk, &pat) || !parse_lossy_spec(a[2], &lcfg))
            usage();
        bool has_from = false;
        for (int i = 3; i < n; i++) {
            if (strcmp(a[i], "--volume") == 0 && i + 1 < n) {
                if (!parse_lossy_volume(a[++i], &vol))
                    usage();
            } else if (strcmp(a[i], "--existing") == 0) {
                flags |= TSDB_LOSSY_RULE_EXISTING;
            } else if (strcmp(a[i], "--from") == 0 && i + 1 < n) {
                const char *fv = a[++i];
                if (strcmp(fv, "all") == 0)
                    lcfg.from_ts = TSDB_LOSSY_TS_ALL;
                else if (strcmp(fv, "now") == 0)
                    lcfg.from_ts = TSDB_LOSSY_TS_NOW;
                else if (!parse_time(fv, &lcfg.from_ts))
                    usage();
                has_from = true;
            } else {
                usage();
            }
        }
        if (!has_from)
            lcfg.from_ts = (flags & TSDB_LOSSY_RULE_EXISTING) ? TSDB_LOSSY_TS_NOW : TSDB_LOSSY_TS_ALL;
        uint64_t rid = 0;
        rc = c ? tsdbc_lossy_rule_add(c, vol, sk, pat, &lcfg, flags, &rid)
               : tsdb_lossy_rule_add(db, vol, sk, pat, &lcfg, flags, &rid);
        if (rc != 0)
            die("lossy rule add", rc);
        char lb[128];
        format_lossy_spec(&lcfg, lb, sizeof lb);
        if (vol == TSDB_LOSSY_RULE_ALL_VOLUMES)
            printf("ok\tvol=all\t%s\t%s\t%s\n", a[1], lb,
                   (flags & TSDB_LOSSY_RULE_EXISTING) ? "existing+future" : "future");
        else
            printf("%" PRIu64 "\tvol=%u\t%s\t%s\t%s\n", rid, vol, a[1], lb,
                   (flags & TSDB_LOSSY_RULE_EXISTING) ? "existing+future" : "future");
        return 0;
    }
    if (strcmp(verb, "drop") == 0) {
        if (n < 2 || !(a[1][0] >= '0' && a[1][0] <= '9'))
            usage();
        char *end = NULL;
        errno = 0;
        unsigned long long rid = strtoull(a[1], &end, 10);
        if (errno || !end || end == a[1] || *end != '\0' || rid == 0)
            usage();
        uint32_t vol = 0;
        for (int i = 2; i < n; i++) {
            if (strcmp(a[i], "--volume") == 0 && i + 1 < n) {
                if (!parse_lossy_volume(a[++i], &vol) || vol == TSDB_LOSSY_RULE_ALL_VOLUMES)
                    usage();
            } else {
                usage();
            }
        }
        rc = c ? tsdbc_lossy_rule_drop(c, vol, (uint64_t)rid) : tsdb_lossy_rule_drop(db, vol, (uint64_t)rid);
        if (rc != 0)
            die("lossy rule drop", rc);
        printf("dropped\t%llu\tvol=%u\n", rid, vol);
        return 0;
    }
    if (strcmp(verb, "list") == 0) {
        uint32_t vol = TSDB_LOSSY_RULE_ALL_VOLUMES;
        for (int i = 1; i < n; i++) {
            if (strcmp(a[i], "--volume") == 0 && i + 1 < n) {
                if (!parse_lossy_volume(a[++i], &vol))
                    usage();
            } else {
                usage();
            }
        }
        size_t cnt = 0;
        rc = c ? tsdbc_lossy_rule_list(c, vol, NULL, 0, &cnt) : tsdb_lossy_rule_list(db, vol, NULL, 0, &cnt);
        if (rc != 0)
            die("lossy rule list", rc);
        if (cnt == 0)
            return 0;
        tsdb_lossy_rule *rules = malloc(cnt * sizeof *rules);
        if (!rules)
            die("lossy rule list", TSDB_ERR_NOMEM);
        size_t got = cnt;
        rc = c ? tsdbc_lossy_rule_list(c, vol, rules, cnt, &got) : tsdb_lossy_rule_list(db, vol, rules, cnt, &got);
        if (rc != 0) {
            free(rules);
            die("lossy rule list", rc);
        }
        for (size_t i = 0; i < got && i < cnt; i++)
            print_lossy_rule(&rules[i]);
        free(rules);
        return 0;
    }
    usage();
    return 2;
}

static void print_summary_rule(const tsdb_summary_rule *r)
{
    const char *kn = "all";
    if (r->sel_kind == TSDB_LOSSY_SEL_PREFIX)
        kn = "prefix";
    else if (r->sel_kind == TSDB_LOSSY_SEL_NAME)
        kn = "name";
    else if (r->sel_kind == TSDB_LOSSY_SEL_GLOB)
        kn = "glob";
    printf("%" PRIu64 "\tvol=%u\t", r->id, r->volume);
    if (r->sel_kind == TSDB_LOSSY_SEL_ALL)
        printf("all");
    else
        printf("%s:%s", kn, r->pattern);
    printf("\tafter=%" PRId64 "ms\tinterval=%" PRId64 "ms\t%s\n", r->policy.summarize_after_ms, r->policy.interval_ms,
           (r->flags & TSDB_LOSSY_RULE_EXISTING) ? "existing+future" : "future");
}

static int summarize_rule_exec(tsdb *db, tsdbc *c, int n, char **a)
{
    if (n < 1)
        usage();
    const char *verb = a[0];
    int rc = 0;
    if (strcmp(verb, "add") == 0) {
        uint32_t sk = UINT32_MAX, vol = TSDB_LOSSY_RULE_ALL_VOLUMES, flags = 0;
        const char *pat = "";
        int64_t after = -1, iv = -1;
        for (int i = 1; i < n; i++) {
            if (strcmp(a[i], "--all") == 0) {
                if (sk != UINT32_MAX)
                    usage();
                sk = TSDB_LOSSY_SEL_ALL;
                pat = "";
            } else if (strcmp(a[i], "--prefix") == 0 && i + 1 < n) {
                if (sk != UINT32_MAX)
                    usage();
                sk = TSDB_LOSSY_SEL_PREFIX;
                pat = a[++i];
            } else if (strcmp(a[i], "--name") == 0 && i + 1 < n) {
                if (sk != UINT32_MAX)
                    usage();
                sk = TSDB_LOSSY_SEL_NAME;
                pat = a[++i];
            } else if (strcmp(a[i], "--glob") == 0 && i + 1 < n) {
                if (sk != UINT32_MAX)
                    usage();
                sk = TSDB_LOSSY_SEL_GLOB;
                pat = a[++i];
            } else if (strcmp(a[i], "--after") == 0 && i + 1 < n) {
                if (!parse_interval(a[++i], &after) || after <= 0)
                    usage();
            } else if (strcmp(a[i], "--interval") == 0 && i + 1 < n) {
                if (!parse_interval(a[++i], &iv) || iv <= 0)
                    usage();
            } else if (strcmp(a[i], "--existing") == 0) {
                flags |= TSDB_LOSSY_RULE_EXISTING;
            } else if (strcmp(a[i], "--volume") == 0 && i + 1 < n) {
                if (!parse_lossy_volume(a[++i], &vol))
                    usage();
            } else {
                usage();
            }
        }
        if (sk == UINT32_MAX || after <= 0 || iv <= 0)
            usage();
        tsdb_summary_policy pol = {after, iv};
        uint64_t rid = 0;
        rc = c ? tsdbc_summary_rule_add(c, vol, sk, pat, &pol, flags, &rid)
               : tsdb_summary_rule_add(db, vol, sk, pat, &pol, flags, &rid);
        if (rc != 0)
            die("summarize rule add", rc);
        if (vol == TSDB_LOSSY_RULE_ALL_VOLUMES)
            printf("ok\tvol=all\tafter=%" PRId64 "ms\tinterval=%" PRId64 "ms\t%s\n", after, iv,
                   (flags & TSDB_LOSSY_RULE_EXISTING) ? "existing+future" : "future");
        else
            printf("%" PRIu64 "\tvol=%u\tafter=%" PRId64 "ms\tinterval=%" PRId64 "ms\t%s\n", rid, vol, after, iv,
                   (flags & TSDB_LOSSY_RULE_EXISTING) ? "existing+future" : "future");
        return 0;
    }
    if (strcmp(verb, "drop") == 0) {
        if (n < 2 || !(a[1][0] >= '0' && a[1][0] <= '9'))
            usage();
        char *end = NULL;
        errno = 0;
        unsigned long long rid = strtoull(a[1], &end, 10);
        if (errno || !end || end == a[1] || *end != '\0' || rid == 0)
            usage();
        uint32_t vol = 0;
        for (int i = 2; i < n; i++) {
            if (strcmp(a[i], "--volume") == 0 && i + 1 < n) {
                if (!parse_lossy_volume(a[++i], &vol) || vol == TSDB_LOSSY_RULE_ALL_VOLUMES)
                    usage();
            } else {
                usage();
            }
        }
        rc = c ? tsdbc_summary_rule_drop(c, vol, (uint64_t)rid) : tsdb_summary_rule_drop(db, vol, (uint64_t)rid);
        if (rc != 0)
            die("summarize rule drop", rc);
        printf("dropped\t%llu\tvol=%u\n", rid, vol);
        return 0;
    }
    if (strcmp(verb, "list") == 0) {
        uint32_t vol = TSDB_LOSSY_RULE_ALL_VOLUMES;
        for (int i = 1; i < n; i++) {
            if (strcmp(a[i], "--volume") == 0 && i + 1 < n) {
                if (!parse_lossy_volume(a[++i], &vol))
                    usage();
            } else {
                usage();
            }
        }
        size_t cnt = 0;
        rc = c ? tsdbc_summary_rule_list(c, vol, NULL, 0, &cnt) : tsdb_summary_rule_list(db, vol, NULL, 0, &cnt);
        if (rc != 0)
            die("summarize rule list", rc);
        if (cnt == 0)
            return 0;
        tsdb_summary_rule *rules = malloc(cnt * sizeof *rules);
        if (!rules)
            die("summarize rule list", TSDB_ERR_NOMEM);
        size_t got = cnt;
        rc = c ? tsdbc_summary_rule_list(c, vol, rules, cnt, &got) : tsdb_summary_rule_list(db, vol, rules, cnt, &got);
        if (rc != 0) {
            free(rules);
            die("summarize rule list", rc);
        }
        for (size_t i = 0; i < got && i < cnt; i++)
            print_summary_rule(&rules[i]);
        free(rules);
        return 0;
    }
    usage();
    return 2;
}

static int summarize_exec(tsdb *db, tsdbc *c, int n, char **a)
{
    if (n < 1)
        usage();
    if (strcmp(a[0], "rule") == 0)
        return summarize_rule_exec(db, c, n - 1, a + 1);
    if (strcmp(a[0], "get") == 0) {
        if (n != 2)
            usage();
        tsdb_sid id;
        int rc = c ? tsdbc_series(c, a[1], 0, &id) : tsdb_series_lookup(db, a[1], &id);
        if (rc != 0)
            die(a[1], rc);
        tsdb_summary_policy pol = {0, 0};
        rc = c ? tsdbc_series_summary(c, id, &pol) : tsdb_series_summary(db, id, &pol);
        if (rc != 0)
            die(a[1], rc);
        if (pol.summarize_after_ms == 0 && pol.interval_ms == 0)
            printf("%s\toff\n", a[1]);
        else
            printf("%s\tafter=%" PRId64 "ms\tinterval=%" PRId64 "ms\n", a[1], pol.summarize_after_ms, pol.interval_ms);
        return 0;
    }
    if (strcmp(a[0], "set") == 0) {
        if (n < 3)
            usage();
        const char *sname = a[1];
        bool disable = false;
        int64_t after = -1, iv = -1;
        for (int i = 2; i < n; i++) {
            if (strcmp(a[i], "off") == 0 || strcmp(a[i], "--disable") == 0) {
                disable = true;
            } else if (strcmp(a[i], "--after") == 0 && i + 1 < n) {
                if (!parse_interval(a[++i], &after) || after <= 0)
                    usage();
            } else if (strcmp(a[i], "--interval") == 0 && i + 1 < n) {
                if (!parse_interval(a[++i], &iv) || iv <= 0)
                    usage();
            } else {
                usage();
            }
        }
        if (disable && (after >= 0 || iv >= 0))
            usage();
        if (!disable && (after <= 0 || iv <= 0))
            usage();
        tsdb_sid id;
        int rc = c ? tsdbc_series(c, sname, 0, &id) : tsdb_series_lookup(db, sname, &id);
        if (rc != 0)
            die(sname, rc);
        tsdb_summary_policy pol = disable ? (tsdb_summary_policy){0, 0} : (tsdb_summary_policy){after, iv};
        rc = c ? tsdbc_series_set_summary(c, id, &pol) : tsdb_series_set_summary(db, id, &pol);
        if (rc != 0)
            die(sname, rc);
        if (disable)
            printf("%s\toff\n", sname);
        else
            printf("%s\tafter=%" PRId64 "ms\tinterval=%" PRId64 "ms\n", sname, pol.summarize_after_ms, pol.interval_ms);
        return 0;
    }
    usage();
    return 2;
}

static int summarize_online(const char *server, const char *login, const char *pwfile, int n, char **a)
{
    tsdbc *c;
    int rc = cli_connect(server, login, pwfile, &c);
    if (rc)
        exit(rc);
    rc = summarize_exec(NULL, c, n, a);
    tsdbc_close(c);
    return rc;
}

static int lossy_online(const char *server, const char *login, const char *pwfile, int n, char **a)
{
    if (n < 1)
        usage();
    if (strcmp(a[0], "rule") == 0) {
        tsdbc *c;
        int rc = cli_connect(server, login, pwfile, &c);
        if (rc)
            exit(rc);
        rc = lossy_rule_exec(NULL, c, n - 1, a + 1);
        tsdbc_close(c);
        return rc;
    }
    bool is_set = n >= 2;
    tsdb_lossy lcfg = {0};
    if (is_set) {
        if (!parse_lossy_spec(a[1], &lcfg))
            usage();
        lcfg.from_ts = TSDB_LOSSY_TS_NOW;
        for (int i = 2; i < n; i++) {
            if (strcmp(a[i], "--from") == 0 && i + 1 < n) {
                if (!parse_time(a[++i], &lcfg.from_ts))
                    usage();
            } else {
                usage();
            }
        }
    }
    tsdbc *c;
    int rc = cli_connect(server, login, pwfile, &c);
    if (rc)
        exit(rc);
    tsdb_sid id;
    if ((rc = tsdbc_series(c, a[0], 0, &id)) != 0)
        die(a[0], rc);
    if (is_set) {
        int64_t eff = 0;
        if ((rc = tsdbc_series_set_lossy(c, id, &lcfg, &eff)) != 0)
            die(a[0], rc);
        char lb[128], tb[40];
        format_lossy_spec(&lcfg, lb, sizeof lb);
        format_time(eff, tb, sizeof tb);
        printf("%s\t%s\tfrom %s\n", a[0], lb, tb);
    } else {
        tsdb_lossy cur;
        if ((rc = tsdbc_series_lossy(c, id, &cur)) != 0)
            die(a[0], rc);
        char lb[128];
        format_lossy_spec(&cur, lb, sizeof lb);
        printf("%s\t%s\n", a[0], lb);
        tsdb_lossy hist[TSDB_LOSSY_HISTORY_MAX];
        size_t cnt = 0;
        if ((rc = tsdbc_series_lossy_history(c, id, hist, TSDB_LOSSY_HISTORY_MAX, &cnt)) != 0)
            die(a[0], rc);
        for (size_t i = 0; i < cnt; i++) {
            char hb[128], tb[40];
            format_lossy_spec(&hist[i], hb, sizeof hb);
            if (hist[i].from_ts == INT64_MIN)
                snprintf(tb, sizeof tb, "all");
            else
                format_time(hist[i].from_ts, tb, sizeof tb);
            printf("  [%zu]\tfrom %s\t%s\n", i, tb, hb);
        }
    }
    tsdbc_close(c);
    return 0;
}

/* Configuration file (docs/config.md): the settings of the commands that talk to a server, so that a login and a
 * cluster secret need not be typed each time. `tsdb user ... --server`, `tsdb stats ... --server`, `tsdb cluster`,
 * and explicit `--server` invocations of `import`, `create`, `lossy`, `summarize`, `query`, and `latest` read it; the commands
 * on a directory take nothing from it. `tsdb --config FILE` names it, `--no-config` reads none, otherwise
 * $XDG_CONFIG_HOME/tsdb/tsdb.properties, ~/.config/tsdb/tsdb.properties or /etc/tsdb/tsdb.properties, the first that
 * exists. The command line wins: an option that is on it is not taken from the file. */
static const struct cfg_key cli_keys[] = {
    {"client.server", "server", CFG_STR, 0, NULL, "", "HOST:PORT of a running tsdbd: `tsdb user VERB ... ` and `tsdb stats series`, `tenants` and `hot` go "
                                                      "through it (even without --server) and log in as client.login."},
    {"client.login", "login", CFG_STR, 0, NULL, "", "The user to log in as."},
    {"client.login.password.file", "login-password-file", CFG_STR, 0, NULL, "",
     "A file with that user's password (mode 600). Passwords are never written in the configuration file itself."},
    {"client.tls", "tls", CFG_BOOL, 0, NULL, "false", "Use TLS when connecting to a running tsdbd (--server)."},
    {"client.tls.ca", "tls-ca", CFG_STR, 0, NULL, "", "CA bundle PEM file for verifying the server certificate (requires client.tls)."},
    {"client.tls.cert", "tls-cert", CFG_STR, 0, NULL, "", "Client certificate chain PEM file for mTLS (requires client.tls and client.tls.key)."},
    {"client.tls.key", "tls-key", CFG_STR, 0, NULL, "", "Client private key PEM file for mTLS (requires client.tls and client.tls.cert)."},
    {"client.tls.sni", "tls-sni", CFG_STR, 0, NULL, "", "Override the TLS SNI and verification hostname (requires client.tls)."},
    {"client.tls.min.version", "tls-min-version", CFG_ENUM, 0, "1.2|1.3", "1.2",
     "Minimum TLS protocol version for client connections: 1.2 or 1.3."},
    {"client.tls.insecure", "tls-insecure", CFG_BOOL, 0, NULL, "false",
     "Disable server certificate and hostname verification (testing only; requires client.tls)."},
    {"cluster.secret.file", "secret-file", CFG_STR, 0, NULL, "", "The cluster's shared secret file, for `tsdb cluster`."},
    {"cluster.peer.tls.cert", "peer-tls-cert", CFG_STR, 0, NULL, "",
     "Client certificate chain PEM file for mTLS to the cluster peer port (`tsdb cluster`)."},
    {"cluster.peer.tls.key", "peer-tls-key", CFG_STR, 0, NULL, "",
     "Client private key PEM file for mTLS to the cluster peer port (`tsdb cluster`)."},
    {"cluster.peer.tls.ca", "peer-tls-ca", CFG_STR, 0, NULL, "",
     "CA bundle PEM file for verifying the cluster peer port certificate (`tsdb cluster`)."},
    {"cluster.peer.tls.min.version", "peer-tls-min-version", CFG_ENUM, 0, "1.2|1.3", "1.2",
     "Minimum TLS protocol version for `tsdb cluster` peer-port connections: 1.2 or 1.3."},
    {NULL, "config", CFG_STR, 0, NULL, "", "Names the file itself (the first argument: `tsdb --config FILE ...`)."},
    {NULL, "no-config", CFG_STR, 0, NULL, "", "Reads no file."},
    {NULL, "check-config", CFG_STR, 0, NULL, "",
     "Checks the file and prints the effective settings (`tsdb --check-config`)."},
    {NULL, "config-keys", CFG_STR, 0, NULL, "", "Prints the table of keys (Markdown)."},
};
#define CLI_NKEYS (sizeof cli_keys / sizeof cli_keys[0])

/* 1: loaded into *c; 0: no file (none named, none in the usual places); exits with status 2 when one is wrong. */
/* 1: the file is there, 0: it is not (ENOENT, ENOTDIR); any other error is a file that exists and cannot be looked
 * at: not "no file", which would run on defaults without a word. */
static int cfg_exists(const char *path)
{
    struct stat st;
    if (stat(path, &st) == 0)
        return 1;
    if (errno != ENOENT && errno != ENOTDIR) {
        fprintf(stderr, "tsdb: %s: %s\n", path, strerror(errno));
        exit(2);
    }
    return 0;
}

static int cli_cfg_load(struct cfg *c, const char *path, int none)
{
    char buf[4096], err[1024];
    if (none)
        return 0;
    if (!path) {
        const char *x = getenv("XDG_CONFIG_HOME"), *h = getenv("HOME");
        if (x && *x == '/' && snprintf(buf, sizeof buf, "%s/tsdb/tsdb.properties", x) < (int)sizeof buf &&
            cfg_exists(buf))
            path = buf;
        else if (h && *h == '/' && snprintf(buf, sizeof buf, "%s/.config/tsdb/tsdb.properties", h) < (int)sizeof buf &&
                 cfg_exists(buf))
            path = buf;
        else if (cfg_exists("/etc/tsdb/tsdb.properties"))
            path = "/etc/tsdb/tsdb.properties";
        else
            return 0;
    }
    if (cfg_load_file(path, cli_keys, CLI_NKEYS, c, err, sizeof err) != 0) {
        fprintf(stderr, "tsdb: %s\n", err);
        exit(2);
    }
    return 1;
}

static int is_user_verb(const char *v)
{
    static const char *const verbs[] = {"add", "passwd", "drop", "alter", "grant", "revoke", "list", "compact", "whoami"};
    for (size_t i = 0; i < sizeof verbs / sizeof verbs[0]; i++)
        if (strcmp(v, verbs[i]) == 0)
            return 1;
    return 0;
}

/* argv with the options of the file that match prefix added at the end; *argc is the new count. */
static char **cli_with_cfg(struct cfg *c, int *argc, char **argv, const char *prefix)
{
    if (prefix && strcmp(prefix, "client.") == 0) {
        const char *tv = NULL;
        for (size_t i = 0; i < CLI_NKEYS; i++) {
            if (cli_keys[i].key && strcmp(cli_keys[i].key, "client.tls") == 0 &&
                cfg_on_cmdline(*argc, argv, &cli_keys[i], &tv) && tv && strcmp(tv, "false") == 0) {
                char dropped[256];
                cfg_drop(c, "client.tls.", NULL, dropped, sizeof dropped);
                break;
            }
        }
    }
    size_t n;
    char **a = cfg_args(c, *argc, argv, prefix, &n);
    char **nv = a ? malloc((size_t)(*argc + 1 + (int)n) * sizeof *nv) : NULL;
    if (!nv) {
        fprintf(stderr, "tsdb: out of memory\n");
        exit(1);
    }
    /* Insert config flags before any "--" end-of-options marker so they are parsed as options, not positional args. */
    int split = *argc;
    for (int i = 1; i < *argc; i++) {
        if (strcmp(argv[i], "--") == 0) {
            split = i;
            break;
        }
    }
    memcpy(nv, argv, (size_t)split * sizeof *nv);
    memcpy(nv + split, a, n * sizeof *nv);
    if (split < *argc)
        memcpy(nv + split + n, argv + split, (size_t)(*argc - split) * sizeof *nv);
    nv[*argc + (int)n] = NULL;
    *argc += (int)n;
    free(a); /* the strings are the cfg's, which lives until the process ends */
    /* nv is not freed: the new argv is read until the command ends; the static keeps it reachable for LeakSanitizer */
    static char **volatile keep_nv;
    keep_nv = nv;
    (void)keep_nv;
    return nv;
}

extern uint64_t xxh64(const void *data, size_t len, uint64_t seed);

/* Line i (from 1) of VOLUMES, len bytes, NUL-terminated in place of '\n'; matches src/volumes.c:vol_line_ok. */
static bool vol_line_ok_cli(const char *line, size_t len, size_t i)
{
    if (len < 10 || memchr(line, '\0', len) || line[8] != ' ')
        return false;
    for (int j = 0; j < 8; j++)
        if (!isxdigit((unsigned char)line[j]))
            return false;
    unsigned check = 0;
    int pos = 0;
    return sscanf(line, "%8x %n", &check, &pos) == 1 && pos == 9 &&
           check == (uint32_t)xxh64(line + 9, len - 9, i);
}

/* Checks whether `path` is a volume of `dir`: `dir` itself, or listed in `dir/VOLUMES`. Returns 0 if so,
 * non-zero after printing a clear diagnostic to stderr otherwise. */
static int check_volume_of_dir(const char *dir, const char *path)
{
    struct stat sdir, spath;
    if (stat(dir, &sdir) != 0) {
        fprintf(stderr, "tsdb: %s: %s\n", dir, strerror(errno));
        return 1;
    }
    if (!S_ISDIR(sdir.st_mode)) {
        fprintf(stderr, "tsdb: %s: %s\n", dir, strerror(ENOTDIR));
        return 1;
    }
    size_t plen = strlen(path);
    while (plen > 1 && path[plen - 1] == '/')
        plen--;
    char pbuf[PATH_MAX];
    const char *pp = path;
    if (path[plen] != '\0') {
        if (plen >= sizeof pbuf) {
            fprintf(stderr, "tsdb: %s: %s\n", path, strerror(ENAMETOOLONG));
            return 1;
        }
        memcpy(pbuf, path, plen);
        pbuf[plen] = '\0';
        pp = pbuf;
    }
    if (lstat(pp, &spath) != 0) {
        fprintf(stderr, "tsdb: %s: %s\n", path, strerror(errno));
        return 1;
    }
    if (S_ISLNK(spath.st_mode)) {
        fprintf(stderr, "tsdb: %s: %s\n", path, strerror(ELOOP));
        return 1;
    }
    if (!S_ISDIR(spath.st_mode)) {
        fprintf(stderr, "tsdb: %s: %s\n", path, strerror(ENOTDIR));
        return 1;
    }
    if (sdir.st_dev == spath.st_dev && sdir.st_ino == spath.st_ino)
        return 0;
    int dfd = open(dir, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (dfd < 0) {
        fprintf(stderr, "tsdb: %s: %s\n", dir, strerror(errno));
        return 1;
    }
    int vfd = openat(dfd, "VOLUMES", O_RDONLY | O_CLOEXEC);
    close(dfd);
    if (vfd < 0) {
        if (errno == ENOENT)
            fprintf(stderr, "tsdb: %s is not a volume of %s\n", path, dir);
        else
            fprintf(stderr, "tsdb: %s/VOLUMES: %s\n", dir, strerror(errno));
        return 1;
    }
    FILE *f = fdopen(vfd, "r");
    if (!f) {
        close(vfd);
        fprintf(stderr, "tsdb: %s/VOLUMES: %s\n", dir, strerror(errno));
        return 1;
    }
    char *canon = realpath(path, NULL);
    char *line = NULL;
    size_t cap = 0;
    ssize_t len;
    size_t line_no = 0;
    bool found = false, damaged = false;
    int rd_err = 0;
    errno = 0;
    while ((len = getline(&line, &cap, f)) > 0) {
        if (line[len - 1] != '\n')
            break; /* torn tail: never an acknowledged volume */
        line[--len] = '\0';
        line_no++;
        if (!vol_line_ok_cli(line, (size_t)len, line_no)) {
            damaged = true;
            break;
        }
        const char *vp = line + 9;
        struct stat sv;
        if ((stat(vp, &sv) == 0 && sv.st_dev == spath.st_dev && sv.st_ino == spath.st_ino) ||
            (canon && strcmp(canon, vp) == 0)) {
            found = true;
            break;
        }
        errno = 0;
    }
    if (ferror(f))
        rd_err = errno ? errno : EIO;
    free(line);
    free(canon);
    fclose(f);
    if (rd_err) {
        fprintf(stderr, "tsdb: %s/VOLUMES: %s\n", dir, strerror(rd_err));
        return 1;
    }
    if (damaged) {
        fprintf(stderr, "tsdb: %s/VOLUMES: line %zu is damaged\n", dir, line_no);
        return 1;
    }
    if (!found) {
        fprintf(stderr, "tsdb: %s is not a volume of %s\n", path, dir);
        return 1;
    }
    return 0;
}

/* -------------------------------------------------------------------- tier */

static int tier_usage(void)
{
    fprintf(stderr,
            "usage: tsdb <dir> tier add PATH[:CLASS] [--single-copy] [--allow-shared-device]\n"
            "       tsdb <dir> tier set [--redundancy K+M] [--after DUR] [--high-pct N] [--volume N]\n"
            "                           [--young-high-pct N] [--rebuild-mb-s N] [--scrub-mb-s N] [--scrub-days N]\n"
            "       tsdb <dir> tier lost STORE (--replace PATH | --shrink)\n"
            "       tsdb <dir> tier salvage [--partition P] [--force]\n"
            "       tsdb <dir> tier status [--json]\n");
    return 2;
}

static bool tier_parse_u32(const char *s, uint32_t lo, uint32_t hi, uint32_t *out)
{
    if (!s || !isdigit((unsigned char)*s))
        return false;
    char *end = NULL;
    errno = 0;
    unsigned long long v = strtoull(s, &end, 10);
    if (errno || !end || *end || v < lo || v > hi)
        return false;
    *out = (uint32_t)v;
    return true;
}

static bool tier_parse_i64(const char *s, int64_t *out)
{
    if (!s || !*s)
        return false;
    const char *p = (*s == '-') ? s + 1 : s;
    if (!isdigit((unsigned char)*p))
        return false;
    char *end = NULL;
    errno = 0;
    long long v = strtoll(s, &end, 10);
    if (errno || !end || *end)
        return false;
    *out = (int64_t)v;
    return true;
}

/* Duration in seconds: plain seconds or with unit s, m, h, d, w (0 .. max_s). */
static bool tier_parse_dur_s(const char *s, uint64_t max_s, uint64_t *out)
{
    if (!s || !isdigit((unsigned char)*s))
        return false;
    char *end = NULL;
    errno = 0;
    unsigned long long v = strtoull(s, &end, 10);
    if (errno || !end || end == s)
        return false;
    uint64_t mult = 1;
    if (*end) {
        if (end[1] != '\0')
            return false;
        if (*end == 's')
            mult = 1;
        else if (*end == 'm')
            mult = 60;
        else if (*end == 'h')
            mult = 3600;
        else if (*end == 'd')
            mult = 86400;
        else if (*end == 'w')
            mult = 604800;
        else
            return false;
    }
    if (v > max_s / mult)
        return false;
    *out = (uint64_t)v * mult;
    return true;
}

static bool tier_parse_redundancy(const char *s, uint16_t *k_out, uint16_t *m_out)
{
    if (!s || !*s)
        return false;
    const char *plus = strchr(s, '+');
    if (!plus || plus == s || !plus[1] || strchr(plus + 1, '+'))
        return false;
    char kbuf[16];
    size_t klen = (size_t)(plus - s);
    if (klen >= sizeof kbuf)
        return false;
    memcpy(kbuf, s, klen);
    kbuf[klen] = '\0';
    uint32_t k = 0, m = 0;
    if (!tier_parse_u32(kbuf, 1, CHUNK_K_MAX, &k) || !tier_parse_u32(plus + 1, 0, CHUNK_M_MAX, &m))
        return false;
    if (m == 0 && k != 1)
        return false;
    *k_out = (uint16_t)k;
    *m_out = (uint16_t)m;
    return true;
}

/* Split PATH[:CLASS] on the last ':' after the last '/' (as `tsdb disk init` does). */
static int tier_parse_path_class(const char *arg, char *pathbuf, size_t pathcap, const char **cls_out,
                                 uint8_t *cls_val_out)
{
    const char *slash = strrchr(arg, '/');
    const char *colon = strrchr(slash ? slash + 1 : arg, ':');
    if (colon) {
        size_t plen = (size_t)(colon - arg);
        if (plen == 0 || plen >= pathcap) {
            fprintf(stderr, "tsdb: tier add: invalid path '%s'\n", arg);
            return 2;
        }
        if (!colon[1] || tiers_class_parse(colon + 1, cls_val_out) != 0) {
            fprintf(stderr, "tsdb: tier add: unknown class '%s' (expected nvme, ssd, hdd or unknown)\n", colon + 1);
            return 2;
        }
        memcpy(pathbuf, arg, plen);
        pathbuf[plen] = '\0';
        *cls_out = colon + 1;
    } else {
        if (strlen(arg) >= pathcap) {
            fprintf(stderr, "tsdb: tier add: path too long\n");
            return 2;
        }
        snprintf(pathbuf, pathcap, "%s", arg);
        *cls_out = NULL;
        *cls_val_out = TSDB_TIER_CLASS_UNKNOWN;
    }
    return 0;
}

#ifdef TSDB_EC
/* Declared in src/tier.h (not included here to avoid pulling in src/internal.h). */
extern bool tier_default_geom(int nstores, bool all_single_copy, int *k_out, int *m_out);

static int tier_ofd_lock(int fd, short type)
{
    struct flock fl = {.l_type = type, .l_whence = SEEK_SET};
    int r;
    while ((r = fcntl(fd, F_OFD_SETLKW, &fl)) != 0 && errno == EINTR)
        ;
    return r == 0 ? 0 : TSDB_ERR_IO;
}

static int tier_read_fd_all(int fd, size_t max_bytes, char **out, size_t *len_out)
{
    *out = NULL;
    *len_out = 0;
    struct stat st;
    if (fstat(fd, &st) != 0 || !S_ISREG(st.st_mode) || st.st_size < 0 || (uint64_t)st.st_size > max_bytes)
        return TSDB_ERR_IO;
    size_t sz = (size_t)st.st_size;
    char *buf = malloc(sz + 1);
    if (!buf)
        return TSDB_ERR_NOMEM;
    size_t got = 0;
    while (got < sz) {
        ssize_t r = pread(fd, buf + got, sz - got, (off_t)got);
        if (r < 0 && errno == EINTR)
            continue;
        if (r <= 0) {
            free(buf);
            return TSDB_ERR_IO;
        }
        got += (size_t)r;
    }
    buf[sz] = '\0';
    *out = buf;
    *len_out = sz;
    return 0;
}

/* Verify <rootfd>/META belongs to a local single-server database root of this disk format.
 * Matches src/volumes.c:tier_add_impl (rejects unknown requires= and cluster/replica). */
static int tier_check_root_meta(int rootfd, const char *dir)
{
    int fd = openat(rootfd, "META", O_RDONLY | O_NOFOLLOW | O_CLOEXEC);
    if (fd < 0) {
        fprintf(stderr, "tsdb: %s/META: %s\n", dir, strerror(errno));
        return errno == ENOENT ? TSDB_ERR_NOTFOUND : TSDB_ERR_IO;
    }
    char *txt = NULL;
    size_t len = 0;
    int rc = tier_read_fd_all(fd, 1u << 20, &txt, &len);
    close(fd);
    if (rc != 0) {
        fprintf(stderr, "tsdb: %s/META: read failed\n", dir);
        return rc;
    }
    int version = 0;
    long vnum = 0;
    bool bad_req = false;
    for (const char *l = txt; *l;) {
        const char *nl = strchr(l, '\n');
        size_t ll = nl ? (size_t)(nl - l) : strlen(l);
        if (ll > 8 && memcmp(l, "version=", 8) == 0) {
            uint32_t v = 0;
            char tmp[32];
            if (ll - 8 < sizeof tmp) {
                memcpy(tmp, l + 8, ll - 8);
                tmp[ll - 8] = '\0';
                if (tier_parse_u32(tmp, 1, 9999, &v))
                    version = (int)v;
            }
        } else if (ll > 7 && memcmp(l, "volume=", 7) == 0) {
            uint32_t v = 0;
            char tmp[32];
            if (ll - 7 < sizeof tmp) {
                memcpy(tmp, l + 7, ll - 7);
                tmp[ll - 7] = '\0';
                if (tier_parse_u32(tmp, 0, 65535, &v))
                    vnum = (long)v;
                else
                    vnum = -1;
            } else {
                vnum = -1;
            }
        } else if (ll >= 9 && memcmp(l, "requires=", 9) == 0) {
            const char *p = l + 9, *end = l + ll;
            while (p < end) {
                const char *c = memchr(p, ',', (size_t)(end - p));
                size_t tl = c ? (size_t)(c - p) : (size_t)(end - p);
                bool ok_tok = (tl == 0) || (tl == 4 && memcmp(p, "feed", 4) == 0) ||
                              (tl == 7 && memcmp(p, "feedlog", 7) == 0) ||
                              (tl == 4 && memcmp(p, "tier", 4) == 0) || (tl == 2 && memcmp(p, "ec", 2) == 0) ||
                              (tl == 5 && memcmp(p, "lossy", 5) == 0) ||
                              (tl == 11 && memcmp(p, "lossyfilter", 11) == 0);
                if (!ok_tok)
                    bad_req = true;
                p = c ? c + 1 : end;
            }
        }
        l = nl ? nl + 1 : l + ll;
    }
    free(txt);
    if (version != TSDB_FORMAT_VERSION || vnum != 0 || bad_req) {
        fprintf(stderr, "tsdb: %s/META is not a local format %d database root: refused\n", dir, TSDB_FORMAT_VERSION);
        return TSDB_ERR_INVALID;
    }
    return 0;
}

static void tier_free_paths(char **paths, size_t n)
{
    for (size_t i = 0; i < n; i++)
        free(paths[i]);
    free(paths);
}

/* Parse extra volumes from an open VOLUMES fd (ignores an incomplete torn tail without '\n'). */
static int tier_read_volumes_fd(int vfd, const char *dir, char ***paths_out, size_t *n_out)
{
    *paths_out = NULL;
    *n_out = 0;
    char *txt = NULL;
    size_t len = 0;
    int rc = tier_read_fd_all(vfd, 16u << 20, &txt, &len);
    if (rc != 0) {
        fprintf(stderr, "tsdb: %s/VOLUMES: read failed\n", dir);
        return rc;
    }
    char **paths = NULL;
    size_t n = 0, cap = 0;
    for (char *line = txt; line < txt + len;) {
        char *nl = memchr(line, '\n', len - (size_t)(line - txt));
        if (!nl)
            break; /* torn tail: never an acknowledged volume */
        *nl = '\0';
        size_t ll = (size_t)(nl - line);
        if (!vol_line_ok_cli(line, ll, n + 1)) {
            fprintf(stderr, "tsdb: %s/VOLUMES: line %zu is damaged\n", dir, n + 1);
            rc = TSDB_ERR_CORRUPT;
            break;
        }
        if (n == cap) {
            cap = cap ? cap * 2 : 8;
            char **np = realloc(paths, cap * sizeof *np);
            if (!np) {
                rc = TSDB_ERR_NOMEM;
                break;
            }
            paths = np;
        }
        paths[n] = strdup(line + 9);
        if (!paths[n]) {
            rc = TSDB_ERR_NOMEM;
            break;
        }
        n++;
        line = nl + 1;
    }
    free(txt);
    if (rc != 0) {
        tier_free_paths(paths, n);
        return rc;
    }
    *paths_out = paths;
    *n_out = n;
    return 0;
}

static void tier_scan_store_bytes(const char *store_path, size_t nvols, uint64_t *store_total, uint64_t *vol_totals,
                                  uint64_t *vol_store_col, size_t store_idx, size_t nstores, bool *partial_out)
{
    int sfd = open(store_path, O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
    if (sfd < 0) {
        fprintf(stderr, "tsdb: tier status: %s: %s (byte counts partial)\n", store_path, strerror(errno));
        *partial_out = true;
        return;
    }
    DIR *sd = fdopendir(sfd);
    if (!sd) {
        fprintf(stderr, "tsdb: tier status: %s: %s (byte counts partial)\n", store_path, strerror(errno));
        close(sfd);
        *partial_out = true;
        return;
    }
    struct dirent *de;
    for (;;) {
        errno = 0;
        de = readdir(sd);
        if (!de) {
            if (errno != 0) {
                fprintf(stderr, "tsdb: tier status: %s: readdir failed: %s (byte counts partial)\n", store_path,
                        strerror(errno));
                *partial_out = true;
            }
            break;
        }
        const char *nm = de->d_name;
        if (nm[0] != 's' || !isdigit((unsigned char)nm[1]))
            continue;
        if (nm[1] == '0' && nm[2] != '\0')
            continue;
        uint32_t vol = 0;
        if (!tier_parse_u32(nm + 1, 0, 65534, &vol))
            continue;
        int vfd = openat(dirfd(sd), nm, O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
        if (vfd < 0) {
            if (errno != ENOENT) {
                fprintf(stderr, "tsdb: tier status: %s/%s: %s (byte counts partial)\n", store_path, nm, strerror(errno));
                *partial_out = true;
            }
            continue;
        }
        DIR *vd = fdopendir(vfd);
        if (!vd) {
            fprintf(stderr, "tsdb: tier status: %s/%s: %s (byte counts partial)\n", store_path, nm, strerror(errno));
            close(vfd);
            *partial_out = true;
            continue;
        }
        struct dirent *fe;
        for (;;) {
            errno = 0;
            fe = readdir(vd);
            if (!fe) {
                if (errno != 0) {
                    fprintf(stderr, "tsdb: tier status: %s/%s: readdir failed: %s (byte counts partial)\n", store_path,
                            nm, strerror(errno));
                    *partial_out = true;
                }
                break;
            }
            size_t fl = strlen(fe->d_name);
            if (fl <= 6 || strcmp(fe->d_name + fl - 6, ".chunk") != 0)
                continue;
            struct stat st;
            if (fstatat(dirfd(vd), fe->d_name, &st, AT_SYMLINK_NOFOLLOW) != 0) {
                if (errno != ENOENT) {
                    fprintf(stderr, "tsdb: tier status: %s/%s/%s: %s (byte counts partial)\n", store_path, nm,
                            fe->d_name, strerror(errno));
                    *partial_out = true;
                }
                continue;
            }
            if (!S_ISREG(st.st_mode) || st.st_size < 0)
                continue;
            uint64_t sz = (uint64_t)st.st_size;
            *store_total += sz;
            if (vol < nvols) {
                vol_totals[vol] += sz;
                vol_store_col[(size_t)vol * nstores + store_idx] += sz;
            }
        }
        closedir(vd);
    }
    closedir(sd);
}

static void tier_scan_vol_ec(const char *vol_path, uint64_t *ec_parts_out, uint64_t *ec_bytes_out, bool *partial_out)
{
    *ec_parts_out = 0;
    *ec_bytes_out = 0;
    int vfd = open(vol_path, O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
    if (vfd < 0) {
        fprintf(stderr, "tsdb: tier status: %s: %s (volume counts partial)\n", vol_path, strerror(errno));
        *partial_out = true;
        return;
    }
    DIR *d = fdopendir(vfd);
    if (!d) {
        fprintf(stderr, "tsdb: tier status: %s: %s (volume counts partial)\n", vol_path, strerror(errno));
        close(vfd);
        *partial_out = true;
        return;
    }
    struct dirent *e;
    for (;;) {
        errno = 0;
        e = readdir(d);
        if (!e) {
            if (errno != 0) {
                fprintf(stderr, "tsdb: tier status: %s: readdir failed: %s (volume counts partial)\n", vol_path,
                        strerror(errno));
                *partial_out = true;
            }
            break;
        }
        const char *nm = e->d_name;
        size_t nl = strlen(nm);
        if (nl <= 3 || strcmp(nm + nl - 3, ".ec") != 0)
            continue;
        if (strncmp(nm, "retired_", 8) == 0 || strncmp(nm, "tmp_", 4) == 0)
            continue;
        struct stat st;
        if (fstatat(dirfd(d), nm, &st, AT_SYMLINK_NOFOLLOW) != 0) {
            if (errno != ENOENT) {
                fprintf(stderr, "tsdb: tier status: %s/%s: %s (volume counts partial)\n", vol_path, nm, strerror(errno));
                *partial_out = true;
            }
            continue;
        }
        if (!S_ISREG(st.st_mode) || st.st_size < 0)
            continue;
        (*ec_parts_out)++;
        *ec_bytes_out += (uint64_t)st.st_size;
    }
    closedir(d);
}

static void json_put_str(FILE *f, const char *s)
{
    fputc('"', f);
    for (const unsigned char *p = (const unsigned char *)s; *p; p++) {
        switch (*p) {
        case '"': fputs("\\\"", f); break;
        case '\\': fputs("\\\\", f); break;
        case '\b': fputs("\\b", f); break;
        case '\f': fputs("\\f", f); break;
        case '\n': fputs("\\n", f); break;
        case '\r': fputs("\\r", f); break;
        case '\t': fputs("\\t", f); break;
        default:
            if (*p < 0x20)
                fprintf(f, "\\u%04x", (unsigned)*p);
            else
                fputc(*p, f);
            break;
        }
    }
    fputc('"', f);
}
#endif /* TSDB_EC */

static int cmd_tier_add(const char *dir, int argc, char **argv)
{
    const char *arg = NULL;
    uint32_t flags = 0;
    for (int i = 0; i < argc; i++) {
        if (strcmp(argv[i], "--single-copy") == 0) {
            flags |= TSDB_TIER_SINGLE_COPY;
        } else if (strcmp(argv[i], "--allow-shared-device") == 0) {
            flags |= TSDB_TIER_ALLOW_SHARED_DEV;
        } else if (!arg && argv[i][0] != '-') {
            arg = argv[i];
        } else {
            return tier_usage();
        }
    }
    if (!arg || !*arg)
        return tier_usage();
    char pathbuf[PATH_MAX];
    const char *cls = NULL;
    uint8_t cls_val = TSDB_TIER_CLASS_UNKNOWN;
    int prc = tier_parse_path_class(arg, pathbuf, sizeof pathbuf, &cls, &cls_val);
    if (prc != 0)
        return prc;
    if (pathbuf[0] != '/') {
        fprintf(stderr, "tsdb: tier add: %s: store path must be absolute\n", pathbuf);
        return 1;
    }
    int rc = tsdb_tier_add_dir(dir, pathbuf, cls, flags);
    if (rc != 0) {
        fprintf(stderr, "tsdb: tier add %s: %s\n", pathbuf, tsdb_strerror(rc));
        return 1;
    }
#ifdef TSDB_EC
    char canon[PATH_MAX];
    const char *shown = realpath(pathbuf, canon) ? canon : pathbuf;
    uint8_t sid[16];
    if (chunk_store_meta_read(shown, sid, NULL) == 0) {
        char hex[33];
        chunk_oid_hex(sid, hex);
        printf("tier store %s: id %s, class %s%s (takes effect when the database is next opened)\n", shown, hex,
               tiers_class_name(cls_val), (flags & TSDB_TIER_SINGLE_COPY) ? ", single-copy" : "");
        return 0;
    }
#endif
    printf("tier store %s: class %s%s (takes effect when the database is next opened)\n", pathbuf,
           tiers_class_name(cls_val), (flags & TSDB_TIER_SINGLE_COPY) ? ", single-copy" : "");
    return 0;
}

static int cmd_tier_set(const char *dir, int argc, char **argv)
{
    tiers_settings s;
    memset(&s, 0, sizeof s);
    uint32_t volume = TIERS_VOL_ALL;
    for (int i = 0; i < argc; i++) {
        if (strcmp(argv[i], "--redundancy") == 0 && i + 1 < argc) {
            const char *val = argv[++i];
            if (!tier_parse_redundancy(val, &s.k, &s.m)) {
                fprintf(stderr, "tsdb: tier set: invalid --redundancy '%s' (expected K+M, K 1..%d, M 0..%d, M=0 only with K=1)\n",
                        val, CHUNK_K_MAX, CHUNK_M_MAX);
                return 2;
            }
            s.set_mask |= TSDB_TIER_SET_REDUNDANCY;
        } else if (strcmp(argv[i], "--after") == 0 && i + 1 < argc) {
            const char *val = argv[++i];
            if (!tier_parse_dur_s(val, 315360000ull, &s.tier_after_s)) {
                fprintf(stderr, "tsdb: tier set: invalid --after '%s' (expected duration e.g. 7d, 24h, 3600s)\n", val);
                return 2;
            }
            s.set_mask |= TSDB_TIER_SET_AFTER;
        } else if (strcmp(argv[i], "--high-pct") == 0 && i + 1 < argc) {
            const char *val = argv[++i];
            if (!tier_parse_u32(val, 1, 100, &s.tier_high_pct)) {
                fprintf(stderr, "tsdb: tier set: invalid --high-pct '%s' (expected 1..100)\n", val);
                return 2;
            }
            s.set_mask |= TSDB_TIER_SET_HIGH_PCT;
        } else if (strcmp(argv[i], "--young-high-pct") == 0 && i + 1 < argc) {
            const char *val = argv[++i];
            if (!tier_parse_u32(val, 1, 100, &s.young_high_pct)) {
                fprintf(stderr, "tsdb: tier set: invalid --young-high-pct '%s' (expected 1..100)\n", val);
                return 2;
            }
            s.set_mask |= TSDB_TIER_SET_YOUNG_HIGH_PCT;
        } else if (strcmp(argv[i], "--rebuild-mb-s") == 0 && i + 1 < argc) {
            const char *val = argv[++i];
            if (!tier_parse_u32(val, 1, 100000, &s.rebuild_mb_s)) {
                fprintf(stderr, "tsdb: tier set: invalid --rebuild-mb-s '%s' (expected 1..100000)\n", val);
                return 2;
            }
            s.set_mask |= TSDB_TIER_SET_REBUILD_MB_S;
        } else if (strcmp(argv[i], "--scrub-mb-s") == 0 && i + 1 < argc) {
            const char *val = argv[++i];
            if (!tier_parse_u32(val, 1, 100000, &s.scrub_mb_s)) {
                fprintf(stderr, "tsdb: tier set: invalid --scrub-mb-s '%s' (expected 1..100000)\n", val);
                return 2;
            }
            s.set_mask |= TSDB_TIER_SET_SCRUB_MB_S;
        } else if (strcmp(argv[i], "--scrub-days") == 0 && i + 1 < argc) {
            const char *val = argv[++i];
            if (!tier_parse_u32(val, 0, 3650, &s.scrub_days)) {
                fprintf(stderr, "tsdb: tier set: invalid --scrub-days '%s' (expected 0..3650)\n", val);
                return 2;
            }
            s.set_mask |= TSDB_TIER_SET_SCRUB_DAYS;
        } else if (strcmp(argv[i], "--volume") == 0 && i + 1 < argc) {
            const char *val = argv[++i];
            if (!tier_parse_u32(val, 0, 65534, &volume)) {
                fprintf(stderr, "tsdb: tier set: invalid --volume '%s' (expected 0..65534)\n", val);
                return 2;
            }
        } else {
            return tier_usage();
        }
    }
    if (s.set_mask == 0) {
        fprintf(stderr, "tsdb: tier set: specify at least one setting\n");
        return tier_usage();
    }
#ifndef TSDB_EC
    (void)dir;
    fprintf(stderr, "tsdb: tier set: not built with the erasure codec (TSDB_EC)\n");
    return 1;
#else
    char root[PATH_MAX];
    if (!realpath(dir, root)) {
        fprintf(stderr, "tsdb: %s: %s\n", dir, strerror(errno));
        return 1;
    }
    int rootfd = open(root, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (rootfd < 0) {
        fprintf(stderr, "tsdb: %s: %s\n", root, strerror(errno));
        return 1;
    }
    int rc = tier_check_root_meta(rootfd, root);
    if (rc != 0) {
        close(rootfd);
        return 1;
    }
    bool vol_existed = faccessat(rootfd, "VOLUMES", F_OK, AT_SYMLINK_NOFOLLOW) == 0;
    int vfd = openat(rootfd, "VOLUMES", O_RDWR | O_CREAT | O_NOFOLLOW | O_CLOEXEC, 0644);
    if (vfd < 0) {
        fprintf(stderr, "tsdb: %s/VOLUMES: %s\n", root, strerror(errno));
        close(rootfd);
        return 1;
    }
    char **vpaths = NULL;
    size_t nv = 0;
    tiers_view tv;
    tiers_view_init(&tv);
    rc = tier_ofd_lock(vfd, F_WRLCK);
    if (rc != 0)
        fprintf(stderr, "tsdb: %s/VOLUMES: lock failed: %s\n", root, strerror(errno));
    if (rc == 0)
        rc = tier_read_volumes_fd(vfd, root, &vpaths, &nv);
    if (rc == 0)
        rc = tiers_load(rootfd, false, false, &tv);
    bool has_db_id = false;
    uint8_t db_id[16];
    if (rc == 0) {
        if (tv.nstores == 0) {
            fprintf(stderr, "tsdb: tier set: %s has no tier stores; add stores with `tier add` first\n", root);
            rc = TSDB_ERR_INVALID;
        } else {
            rc = tiers_db_id_read(rootfd, &has_db_id, db_id);
            if (rc == 0 && !has_db_id) {
                fprintf(stderr, "tsdb: tier set: %s/%s lists %zu store(s) but root META has no db_id=: refused\n",
                        root, TIERS_FILE, tv.nstores);
                rc = TSDB_ERR_CORRUPT;
            }
        }
    }
    if (rc == 0 && volume != TIERS_VOL_ALL && (size_t)volume > nv) {
        fprintf(stderr, "tsdb: tier set: volume %u does not exist (database has %zu volume(s))\n", volume, nv + 1);
        rc = TSDB_ERR_INVALID;
    }
    if (rc == 0 && (s.set_mask & TSDB_TIER_SET_REDUNDANCY)) {
        bool all_sc = true;
        size_t elig_stores = 0;
        size_t active_stores = 0;
        for (size_t i = 0; i < tv.nstores; i++) {
            uint8_t st = tv.stores[i].state;
            if (st == TIERS_STATE_REMOVED || st == TIERS_STATE_SHRINKING)
                continue;
            elig_stores++;
            if (!tv.stores[i].single_copy)
                all_sc = false;
            if (tiers_state_is_active(st))
                active_stores++;
        }
        if (elig_stores == 0)
            all_sc = false;
        if (s.m == 0) {
            if (s.k != 1 || !all_sc) {
                fprintf(stderr, "tsdb: tier set: %u+0 redundancy requires k = 1 and every store to be --single-copy\n",
                        (unsigned)s.k);
                rc = TSDB_ERR_INVALID;
            }
        } else if ((size_t)s.k + (size_t)s.m > elig_stores) {
            fprintf(stderr, "tsdb: tier set: redundancy %u+%u requires %u stores, only %zu configured\n",
                    (unsigned)s.k, (unsigned)s.m, (unsigned)(s.k + s.m), elig_stores);
            rc = TSDB_ERR_INVALID;
        } else if ((size_t)s.k + (size_t)s.m > active_stores) {
            fprintf(stderr, "tsdb: tier set: warning: redundancy %u+%u needs %u stores, only %zu active store(s) "
                            "currently available; settles will wait until lost stores are replaced\n",
                    (unsigned)s.k, (unsigned)s.m, (unsigned)(s.k + s.m), active_stores);
        }
    }
    if (rc == 0) {
        rc = tiers_append_settings(rootfd, true, volume, &s);
        if (rc != 0)
            fprintf(stderr, "tsdb: tier set: %s\n", tsdb_strerror(rc));
        else if (!vol_existed && fsync(rootfd) != 0) {
            fprintf(stderr, "tsdb: tier set: %s: directory fsync failed: %s\n", root, strerror(errno));
            rc = TSDB_ERR_IO;
        }
    }
    tiers_view_free(&tv);
    tier_free_paths(vpaths, nv);
    close(vfd); /* releases VOLUMES OFD write lock */
    close(rootfd);
    if (rc != 0)
        return 1;
    if (volume == TIERS_VOL_ALL)
        printf("tier set (all volumes):");
    else
        printf("tier set (volume %u):", volume);
    if (s.set_mask & TSDB_TIER_SET_REDUNDANCY)
        printf(" redundancy=%u+%u", (unsigned)s.k, (unsigned)s.m);
    if (s.set_mask & TSDB_TIER_SET_AFTER)
        printf(" after=%" PRIu64 "s", s.tier_after_s);
    if (s.set_mask & TSDB_TIER_SET_HIGH_PCT)
        printf(" high_pct=%u%%", s.tier_high_pct);
    if (s.set_mask & TSDB_TIER_SET_YOUNG_HIGH_PCT)
        printf(" young_high_pct=%u%%", s.young_high_pct);
    if (s.set_mask & TSDB_TIER_SET_REBUILD_MB_S)
        printf(" rebuild_mb_s=%u", s.rebuild_mb_s);
    if (s.set_mask & TSDB_TIER_SET_SCRUB_MB_S)
        printf(" scrub_mb_s=%u", s.scrub_mb_s);
    if (s.set_mask & TSDB_TIER_SET_SCRUB_DAYS)
        printf(" scrub_days=%u", s.scrub_days);
    puts(" (takes effect when the database is next opened)");
    return 0;
#endif
}

static int cmd_tier_lost(const char *dir, int argc, char **argv)
{
    const char *store = NULL, *replace_arg = NULL;
    bool shrink = false;
    uint32_t flags = 0;
    for (int i = 0; i < argc; i++) {
        if (strcmp(argv[i], "--replace") == 0 && i + 1 < argc) {
            if (replace_arg)
                return tier_usage();
            replace_arg = argv[++i];
            if (!*replace_arg)
                return tier_usage();
        } else if (strcmp(argv[i], "--shrink") == 0) {
            shrink = true;
        } else if (strcmp(argv[i], "--allow-shared-device") == 0) {
            flags |= TSDB_TIER_ALLOW_SHARED_DEV;
        } else if (strcmp(argv[i], "--single-copy") == 0) {
            flags |= TSDB_TIER_SINGLE_COPY;
        } else if (!store && argv[i][0] != '-') {
            store = argv[i];
        } else {
            return tier_usage();
        }
    }
    if (!store || !*store || (replace_arg != NULL) == shrink) {
        fprintf(stderr, "tsdb: tier lost: specify STORE and exactly one of --replace PATH or --shrink\n");
        return tier_usage();
    }
    if (shrink && (flags & TSDB_TIER_SINGLE_COPY)) {
        fprintf(stderr, "tsdb: tier lost: --single-copy cannot be used with --shrink\n");
        return tier_usage();
    }
#ifndef TSDB_EC
    (void)dir;
    (void)flags;
    (void)shrink;
    fprintf(stderr, "tsdb: tier lost: not built with the erasure codec (TSDB_EC)\n");
    return 1;
#else
    if (shrink) {
        int slot = -1;
        int rc = tierctl_lost_dir(dir, store, NULL, NULL, flags, NULL, &slot);
        if (rc != 0) {
            fprintf(stderr, "tsdb: tier lost %s --shrink: %s\n", store, tsdb_strerror(rc));
            return 1;
        }
        printf("tier store %d marked LOST and SHRINKING (re-encode onto remaining stores will run in the writer or "
               "when the database is next opened)\n",
               slot);
        return 0;
    }
    char pathbuf[PATH_MAX];
    const char *cls = NULL;
    uint8_t cls_val = TSDB_TIER_CLASS_UNKNOWN;
    int prc = tier_parse_path_class(replace_arg, pathbuf, sizeof pathbuf, &cls, &cls_val);
    if (prc != 0)
        return prc;
    if (pathbuf[0] != '/') {
        fprintf(stderr, "tsdb: tier lost: %s: store path must be absolute\n", pathbuf);
        return 1;
    }
    uint8_t new_id[16];
    int slot = -1;
    int rc = tierctl_lost_dir(dir, store, pathbuf, cls, flags, new_id, &slot);
    if (rc != 0) {
        fprintf(stderr, "tsdb: tier lost %s: %s\n", store, tsdb_strerror(rc));
        return 1;
    }
    char hex[33], canon[PATH_MAX];
    chunk_oid_hex(new_id, hex);
    const char *shown = realpath(pathbuf, canon) ? canon : pathbuf;
    printf("tier store %d replaced by %s: id %s (rebuild will run in the writer or when the database is next opened)\n",
           slot, shown, hex);
    return 0;
#endif
}

static int cmd_tier_salvage(const char *dir, int argc, char **argv)
{
    bool have_part = false, force = false;
    int64_t part = 0;
    for (int i = 0; i < argc; i++) {
        if (strcmp(argv[i], "--partition") == 0 && i + 1 < argc) {
            const char *val = argv[++i];
            if (have_part) {
                fprintf(stderr, "tsdb: tier salvage: --partition given twice\n");
                return 2;
            }
            if (!tier_parse_i64(val, &part)) {
                fprintf(stderr, "tsdb: tier salvage: invalid --partition '%s'\n", val);
                return 2;
            }
            have_part = true;
        } else if (strcmp(argv[i], "--force") == 0) {
            force = true;
        } else {
            return tier_usage();
        }
    }
#ifndef TSDB_EC
    (void)dir;
    (void)part;
    (void)force;
    fprintf(stderr, "tsdb: tier salvage: not built with the erasure codec (TSDB_EC)\n");
    return 1;
#else
    tiersalv_report rep;
    int rc = tiersalv_cli(dir, part, !have_part, force, &rep);
    if (rc != 0) {
        fprintf(stderr, "tsdb: tier salvage: %s\n", tsdb_strerror(rc));
        return 1;
    }
    if (rep.restored > 0)
        printf("tier salvage: restored %" PRIu64 " part(s) from intact settled_ copies (0 rows lost)\n", rep.restored);
    printf("tier salvage: retired %" PRIu64 " part(s) across %" PRIu64 " partition(s), %" PRIu64 " rows lost\n",
           rep.parts, rep.partitions, rep.rows_lost);
    if (rep.parts > 0 || rep.restored > 0)
        printf("tier salvage: next step before starting tsdbd: replace each LOST store with "
               "`tsdb %s tier lost <store> --replace <path>`\n",
               dir);
    return 0;
#endif
}

static int cmd_tier_status(const char *dir, int argc, char **argv)
{
    bool json = false;
    for (int i = 0; i < argc; i++) {
        if (strcmp(argv[i], "--json") == 0)
            json = true;
        else
            return tier_usage();
    }
#ifndef TSDB_EC
    (void)dir;
    (void)json;
    fprintf(stderr, "tsdb: tier status: not built with the erasure codec (TSDB_EC)\n");
    return 1;
#else
    char root[PATH_MAX];
    if (!realpath(dir, root)) {
        fprintf(stderr, "tsdb: %s: %s\n", dir, strerror(errno));
        return 1;
    }
    int rootfd = open(root, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (rootfd < 0) {
        fprintf(stderr, "tsdb: %s: %s\n", root, strerror(errno));
        return 1;
    }
    if (tier_check_root_meta(rootfd, root) != 0) {
        close(rootfd);
        return 1;
    }
    char **extra_vols = NULL;
    size_t nextra = 0;
    int vfd = openat(rootfd, "VOLUMES", O_RDONLY | O_NOFOLLOW | O_CLOEXEC);
    if (vfd >= 0) {
        int vrc = tier_ofd_lock(vfd, F_RDLCK);
        if (vrc != 0)
            fprintf(stderr, "tsdb: %s/VOLUMES: lock failed: %s\n", root, strerror(errno));
        else
            vrc = tier_read_volumes_fd(vfd, root, &extra_vols, &nextra);
        close(vfd);
        if (vrc != 0) {
            close(rootfd);
            return 1;
        }
    } else if (errno != ENOENT) {
        fprintf(stderr, "tsdb: %s/VOLUMES: %s\n", root, strerror(errno));
        close(rootfd);
        return 1;
    }
    tiers_view tv;
    tiers_view_init(&tv);
    int rc = tiers_load(rootfd, false, false, &tv);
    if (rc != 0) {
        tier_free_paths(extra_vols, nextra);
        close(rootfd);
        return 1;
    }
    bool has_db_id = false;
    uint8_t db_id[16];
    memset(db_id, 0, sizeof db_id);
    if (tv.nstores > 0) {
        rc = tiers_db_id_read(rootfd, &has_db_id, db_id);
        if (rc != 0 || !has_db_id) {
            fprintf(stderr, "tsdb: %s: %s lists %zu store(s) but root META has no valid db_id=\n", root, TIERS_FILE,
                    tv.nstores);
            tiers_view_free(&tv);
            tier_free_paths(extra_vols, nextra);
            close(rootfd);
            return 1;
        }
    }
    close(rootfd);

    size_t nvols = 1 + nextra;
    size_t nstores = tv.nstores;
    const char **vol_paths = calloc(nvols, sizeof *vol_paths);
    uint64_t *store_bytes = calloc(nstores ? nstores : 1, sizeof *store_bytes);
    uint64_t *store_fs_tot = calloc(nstores ? nstores : 1, sizeof *store_fs_tot);
    uint64_t *store_fs_free = calloc(nstores ? nstores : 1, sizeof *store_fs_free);
    bool *store_has_fs = calloc(nstores ? nstores : 1, sizeof *store_has_fs);
    bool *store_partial = calloc(nstores ? nstores : 1, sizeof *store_partial);
    const char **store_state = calloc(nstores ? nstores : 1, sizeof *store_state);
    tierscrub_store_stats *store_scrub = calloc(nstores ? nstores : 1, sizeof *store_scrub);
    uint64_t *vol_tier_bytes = calloc(nvols, sizeof *vol_tier_bytes);
    uint64_t *vol_ec_parts = calloc(nvols, sizeof *vol_ec_parts);
    uint64_t *vol_ec_bytes = calloc(nvols, sizeof *vol_ec_bytes);
    bool *vol_partial = calloc(nvols, sizeof *vol_partial);
    int *vol_used_pct = calloc(nvols, sizeof *vol_used_pct);
    uint64_t *vol_store_bytes = calloc(nvols * (nstores ? nstores : 1), sizeof *vol_store_bytes);
    if (!vol_paths || !store_bytes || !store_fs_tot || !store_fs_free || !store_has_fs || !store_partial ||
        !store_state || !store_scrub || !vol_tier_bytes || !vol_ec_parts || !vol_ec_bytes || !vol_partial ||
        !vol_used_pct || !vol_store_bytes) {
        free(vol_paths), free(store_bytes), free(store_fs_tot), free(store_fs_free), free(store_has_fs);
        free(store_partial), free(store_state), free(store_scrub), free(vol_tier_bytes), free(vol_ec_parts);
        free(vol_ec_bytes), free(vol_partial), free(vol_used_pct), free(vol_store_bytes);
        tiers_view_free(&tv);
        tier_free_paths(extra_vols, nextra);
        die("tier status", TSDB_ERR_NOMEM);
    }
    vol_paths[0] = root;
    for (size_t i = 0; i < nextra; i++)
        vol_paths[i + 1] = extra_vols[i];

    bool all_sc = true;
    size_t n_up = 0, n_down = 0, n_lost = 0, n_replacing = 0, n_shrinking = 0, n_removed = 0;
    int rb_store = -1, shrink_store = -1;
    uint64_t rb_bytes_done = 0, rb_bytes_est = 0, shrink_objects_left = 0;
    uint64_t total_tier_bytes = 0;
    bool any_store_partial = false;
    for (size_t i = 0; i < nstores; i++) {
        const tiers_store *st = &tv.stores[i];
        if (st->state == TIERS_STATE_REMOVED) {
            store_state[i] = "removed";
            n_removed++;
            continue;
        }
        if (st->state == TIERS_STATE_SHRINKING) {
            store_state[i] = "shrinking";
            n_shrinking++;
            if (shrink_store < 0)
                shrink_store = (int)i;
            continue;
        }
        if (!st->single_copy)
            all_sc = false;
        if (st->state == TIERS_STATE_LOST) {
            store_state[i] = "lost";
            n_lost++;
            continue;
        }
        const uint8_t *expect_id = st->state == TIERS_STATE_REPLACED_BY ? st->replaced_by : st->id;
        uint8_t disk_id[16];
        chunk_store_owner ow;
        int mrc = chunk_store_meta_read(st->path, disk_id, &ow);
        if (mrc == TSDB_ERR_NOTFOUND) {
            store_state[i] = "down_missing";
            n_down++;
        } else if (mrc == TSDB_ERR_CORRUPT) {
            store_state[i] = "down_damaged";
            n_down++;
        } else if (mrc != 0) {
            store_state[i] = "down_ioerr";
            n_down++;
        } else if (memcmp(disk_id, expect_id, 16) != 0 || !ow.db_set || memcmp(ow.db_id, db_id, 16) != 0) {
            store_state[i] = "down_other_id";
            n_down++;
        } else {
            bool is_rb = st->state == TIERS_STATE_REPLACED_BY && tierctl_store_rebuilding(st->path);
            if (is_rb) {
                store_state[i] = "replacing";
                n_replacing++;
            } else {
                store_state[i] = "up";
                n_up++;
            }
            tier_scan_store_bytes(st->path, nvols, &store_bytes[i], vol_tier_bytes, vol_store_bytes, i, nstores,
                                  &store_partial[i]);
            if (store_partial[i])
                any_store_partial = true;
            total_tier_bytes += store_bytes[i];
            if (is_rb && rb_store < 0) {
                rb_store = (int)i;
                rb_bytes_done = store_bytes[i];
            } else if (!is_rb && rb_bytes_est == 0 && store_bytes[i] > 0) {
                rb_bytes_est = store_bytes[i];
            }
            struct statvfs sv;
            if (statvfs(st->path, &sv) == 0 && sv.f_blocks > 0) {
                uint64_t fr = sv.f_frsize ? (uint64_t)sv.f_frsize : (uint64_t)sv.f_bsize;
                store_fs_tot[i] = (uint64_t)sv.f_blocks * fr;
                store_fs_free[i] = (uint64_t)sv.f_bavail * fr;
                store_has_fs[i] = true;
            }
            (void)tierscrub_read_store_file(st->path, &store_scrub[i]);
        }
    }
    size_t n_live = nstores - n_removed;
    size_t n_non_shrinking = n_live - n_shrinking;
    if (n_non_shrinking == 0)
        all_sc = false;
    if (n_shrinking > 0)
        (void)tierctl_count_shrink_objects(&tv, vol_paths, nvols, &shrink_objects_left);

    for (size_t v = 0; v < nvols; v++) {
        tier_scan_vol_ec(vol_paths[v], &vol_ec_parts[v], &vol_ec_bytes[v], &vol_partial[v]);
        struct statvfs sv;
        if (statvfs(vol_paths[v], &sv) == 0 && sv.f_blocks > 0) {
            uint64_t avail = (uint64_t)sv.f_bavail;
            uint64_t used = sv.f_blocks > avail ? (uint64_t)sv.f_blocks - avail : 0;
            vol_used_pct[v] = (int)((used * 100ull) / (uint64_t)sv.f_blocks);
        } else {
            vol_used_pct[v] = -1;
        }
    }

    int gk = 0, gm = 0;
    bool active = false;
    if (n_live > 0) {
        if (tv.global.set_mask & TSDB_TIER_SET_REDUNDANCY) {
            gk = (int)tv.global.k;
            gm = (int)tv.global.m;
            active = true;
        } else if (tier_default_geom((int)n_non_shrinking, all_sc, &gk, &gm)) {
            active = true;
        }
    }
    /* Effective top-level margin is the minimum across global and every volume's redundancy (matching tier_open). */
    bool underneath = active && all_sc && gm == 0;
    int min_m = gm;
    bool have_ec_vol = active && !underneath;
    if (n_live > 0) {
        for (size_t v = 0; v < nvols; v++) {
            tiers_settings vs;
            tiers_view_settings_for(&tv, (uint32_t)v, &vs);
            int vm = (vs.set_mask & TSDB_TIER_SET_REDUNDANCY) ? (int)vs.m : gm;
            bool vact = (vs.set_mask & TSDB_TIER_SET_REDUNDANCY) ? true : active;
            if (!vact)
                continue;
            bool v_under = all_sc && vm == 0;
            if (!v_under) {
                if (!have_ec_vol || vm < min_m)
                    min_m = vm;
                have_ec_vol = true;
                underneath = false;
            }
        }
    }
    size_t n_unavail = n_down + n_lost + n_replacing + n_shrinking;
    int margin = have_ec_vol ? min_m - (int)n_unavail : 0;
    uint64_t settles_waiting = 0;
    uint64_t damaged_cells = 0;
    uint64_t scrub_checked = 0, scrub_damaged = 0, scrub_repaired = 0, scrub_unrepairable = 0;
    uint64_t scrub_oldest_s = 0;
    bool have_scrub_data = false, have_scrub_age = false;
    int scrub_active_store = -1;
    for (size_t i = 0; i < nstores; i++) {
        if (!store_scrub[i].has_data)
            continue;
        have_scrub_data = true;
        scrub_checked += store_scrub[i].chunks_checked;
        scrub_damaged += store_scrub[i].damaged;
        scrub_repaired += store_scrub[i].repaired;
        scrub_unrepairable += store_scrub[i].unrepairable;
        uint64_t outstanding = store_scrub[i].damaged > store_scrub[i].repaired
                                   ? store_scrub[i].damaged - store_scrub[i].repaired
                                   : store_scrub[i].unrepairable;
        damaged_cells += outstanding;
        if (store_scrub[i].cursor_valid && scrub_active_store < 0)
            scrub_active_store = (int)i;
        uint64_t ref_s = store_scrub[i].last_pass_s ? store_scrub[i].last_pass_s : store_scrub[i].first_pass_s;
        if (ref_s > 0 && (!have_scrub_age || store_scrub[i].oldest_age_s > scrub_oldest_s)) {
            scrub_oldest_s = store_scrub[i].oldest_age_s;
            have_scrub_age = true;
        }
    }

    char db_hex[33] = "";
    if (has_db_id)
        chunk_oid_hex(db_id, db_hex);

    if (json) {
        fputs("{\n", stdout);
        printf("  \"configured\": %s,\n", nstores > 0 ? "true" : "false");
        printf("  \"active\": %s,\n", active ? "true" : "false");
        fputs("  \"db_id\": ", stdout);
        if (has_db_id)
            json_put_str(stdout, db_hex);
        else
            fputs("null", stdout);
        fputs(",\n", stdout);
        if (active)
            printf("  \"redundancy\": {\"k\": %d, \"m\": %d},\n", gk, gm);
        else
            fputs("  \"redundancy\": null,\n", stdout);
        if (underneath)
            fputs("  \"margin\": \"underneath\",\n", stdout);
        else if (have_ec_vol)
            printf("  \"margin\": %d,\n", margin);
        else
            fputs("  \"margin\": null,\n", stdout);
        printf("  \"stores_up\": %zu,\n", n_up);
        printf("  \"stores_down\": %zu,\n", n_down);
        printf("  \"stores_lost\": %zu,\n", n_lost);
        printf("  \"stores_replacing\": %zu,\n", n_replacing);
        printf("  \"stores_shrinking\": %zu,\n", n_shrinking);
        printf("  \"stores_removed\": %zu,\n", n_removed);
        printf("  \"total_tier_bytes\": %" PRIu64 ",\n", total_tier_bytes);
        printf("  \"bytes_partial\": %s,\n", any_store_partial ? "true" : "false");
        printf("  \"settings\": {\"after_s\": %" PRIu64 ", \"high_pct\": %u, \"young_high_pct\": %u, "
               "\"rebuild_mb_s\": %u, \"scrub_mb_s\": %u, \"scrub_days\": %u},\n",
               tv.global.tier_after_s, tv.global.tier_high_pct, tv.global.young_high_pct, tv.global.rebuild_mb_s,
               tv.global.scrub_mb_s, tv.global.scrub_days);
        printf("  \"settles_waiting\": %" PRIu64 ",\n", settles_waiting);
        fputs("  \"days_to_full\": null,\n", stdout);
        printf("  \"damaged_cells\": %" PRIu64 ",\n", damaged_cells);
        if (rb_store >= 0)
            printf("  \"rebuild\": {\"active\": true, \"state\": \"rebuilding\", \"store\": %d, "
                   "\"bytes_done\": %" PRIu64 ", \"bytes_est\": %" PRIu64 "},\n",
                   rb_store, rb_bytes_done, rb_bytes_est);
        else
            fputs("  \"rebuild\": {\"active\": false, \"state\": \"idle\"},\n", stdout);
        if (shrink_store >= 0)
            printf("  \"shrink\": {\"active\": true, \"state\": \"shrinking\", \"store\": %d, "
                   "\"objects_left\": %" PRIu64 "},\n",
                   shrink_store, shrink_objects_left);
        else
            fputs("  \"shrink\": {\"active\": false, \"state\": \"idle\"},\n", stdout);
        if (scrub_active_store >= 0) {
            printf("  \"scrub\": {\"active\": true, \"state\": \"scrubbing\", \"store\": %d, "
                   "\"chunks_checked\": %" PRIu64 ", \"damaged\": %" PRIu64 ", \"repaired\": %" PRIu64
                   ", \"unrepairable\": %" PRIu64 ", \"oldest_unscrubbed_s\": ",
                   scrub_active_store, scrub_checked, scrub_damaged, scrub_repaired, scrub_unrepairable);
        } else {
            printf("  \"scrub\": {\"active\": false, \"state\": \"idle\", \"store\": null, "
                   "\"chunks_checked\": %" PRIu64 ", \"damaged\": %" PRIu64 ", \"repaired\": %" PRIu64
                   ", \"unrepairable\": %" PRIu64 ", \"oldest_unscrubbed_s\": ",
                   scrub_checked, scrub_damaged, scrub_repaired, scrub_unrepairable);
        }
        if (have_scrub_age)
            printf("%" PRIu64 "},\n", scrub_oldest_s);
        else
            fputs("null},\n", stdout);
        fputs("  \"stores\": [", stdout);
        for (size_t i = 0; i < nstores; i++) {
            const tiers_store *st = &tv.stores[i];
            const uint8_t *cur_id = st->state == TIERS_STATE_REPLACED_BY ? st->replaced_by : st->id;
            char shex[33];
            chunk_oid_hex(cur_id, shex);
            const char *tstate = st->state == TIERS_STATE_LOST        ? "lost"
                               : st->state == TIERS_STATE_REPLACED_BY ? "replaced"
                               : st->state == TIERS_STATE_SHRINKING   ? "shrinking"
                               : st->state == TIERS_STATE_REMOVED     ? "removed"
                                                                      : "active";
            const tierscrub_store_stats *ss = &store_scrub[i];
            uint64_t ref_s = ss->has_data ? (ss->last_pass_s ? ss->last_pass_s : ss->first_pass_s) : 0;
            uint64_t st_outstanding = ss->damaged > ss->repaired ? ss->damaged - ss->repaired : ss->unrepairable;
            printf("%s\n    {\"index\": %zu, \"id\": \"%s\", \"class\": \"%s\", \"single_copy\": %s, "
                   "\"tiers_state\": \"%s\", \"state\": \"%s\", \"bytes\": %" PRIu64 ", \"bytes_partial\": %s, "
                   "\"damaged_cells\": %" PRIu64 ", \"scrub_chunks_checked\": %" PRIu64 ", \"scrub_damaged\": %" PRIu64
                   ", \"scrub_repaired\": %" PRIu64 ", \"scrub_unrepairable\": %" PRIu64
                   ", \"scrub_passes\": %" PRIu64 ", \"scrub_oldest_s\": ",
                   i ? "," : "", i, shex, tiers_class_name(st->cls), st->single_copy ? "true" : "false", tstate,
                   store_state[i], store_bytes[i], store_partial[i] ? "true" : "false", st_outstanding,
                   ss->chunks_checked, ss->damaged, ss->repaired, ss->unrepairable, ss->passes_done);
            if (ref_s > 0)
                printf("%" PRIu64 ", \"fs_total_bytes\": ", ss->oldest_age_s);
            else
                fputs("null, \"fs_total_bytes\": ", stdout);
            if (store_has_fs[i])
                printf("%" PRIu64 ", \"fs_free_bytes\": %" PRIu64, store_fs_tot[i], store_fs_free[i]);
            else
                fputs("null, \"fs_free_bytes\": null", stdout);
            fputs(", \"path\": ", stdout);
            json_put_str(stdout, st->path);
            fputc('}', stdout);
        }
        fputs(nstores ? "\n  ],\n" : "],\n", stdout);
        fputs("  \"volumes\": [", stdout);
        for (size_t v = 0; v < nvols; v++) {
            tiers_settings vs;
            tiers_view_settings_for(&tv, (uint32_t)v, &vs);
            int vk = gk, vm = gm;
            bool vactive = active;
            if (vs.set_mask & TSDB_TIER_SET_REDUNDANCY) {
                vk = (int)vs.k;
                vm = (int)vs.m;
                vactive = true;
            }
            bool v_under = vactive && all_sc && vm == 0;
            printf("%s\n    {\"volume\": %zu, \"path\": ", v ? "," : "", v);
            json_put_str(stdout, vol_paths[v]);
            printf(", \"tier_bytes\": %" PRIu64 ", \"bytes_partial\": %s, \"ec_parts\": %" PRIu64
                   ", \"ec_index_bytes\": %" PRIu64 ", \"fs_used_pct\": ",
                   vol_tier_bytes[v], (vol_partial[v] || any_store_partial) ? "true" : "false", vol_ec_parts[v],
                   vol_ec_bytes[v]);
            if (vol_used_pct[v] >= 0)
                printf("%d", vol_used_pct[v]);
            else
                fputs("null", stdout);
            if (vactive)
                printf(", \"redundancy\": {\"k\": %d, \"m\": %d}", vk, vm);
            else
                fputs(", \"redundancy\": null", stdout);
            if (v_under)
                fputs(", \"margin\": \"underneath\"", stdout);
            else if (vactive)
                printf(", \"margin\": %d", vm - (int)n_unavail);
            else
                fputs(", \"margin\": null", stdout);
            printf(", \"after_s\": %" PRIu64 ", \"high_pct\": %u, \"bytes_by_store\": [", vs.tier_after_s,
                   vs.tier_high_pct);
            for (size_t i = 0; i < nstores; i++)
                printf("%s{\"store\": %zu, \"bytes\": %" PRIu64 "}", i ? ", " : "", i,
                       vol_store_bytes[v * nstores + i]);
            fputs("]}", stdout);
        }
        fputs("\n  ]\n}\n", stdout);
    } else if (nstores == 0) {
        puts("tier: not configured");
    } else {
        char tot_h[32];
        human((double)total_tier_bytes, tot_h, sizeof tot_h);
        printf("tier: configured (%s, %zu store%s: %zu up, %zu down, %zu lost", active ? "active" : "inactive",
               nstores, nstores == 1 ? "" : "s", n_up, n_down, n_lost);
        if (n_replacing > 0)
            printf(", %zu replacing", n_replacing);
        if (n_shrinking > 0)
            printf(", %zu shrinking", n_shrinking);
        if (n_removed > 0)
            printf(", %zu removed", n_removed);
        puts(")");
        printf("db_id: %s\n", db_hex);
        if (active)
            printf("redundancy: %d+%d\n", gk, gm);
        else
            puts("redundancy: none (need at least 2 stores or --single-copy)");
        if (underneath) {
            if (n_unavail == 0)
                puts("margin: underneath");
            else
                printf("margin: underneath (%zu store(s) unavailable)\n", n_unavail);
        } else if (have_ec_vol) {
            if (margin < 0)
                printf("margin: %d store(s) (below redundancy, %d store(s) short)\n", margin, -margin);
            else
                printf("margin: %d store(s)\n", margin);
        } else {
            puts("margin: none");
        }
        printf("tier_bytes: %s (%" PRIu64 " B)%s\n", tot_h, total_tier_bytes, any_store_partial ? " (partial)" : "");
        printf("settings: after=%" PRIu64 "s high_pct=%u%% young_high_pct=%u%% rebuild_mb_s=%u scrub_mb_s=%u "
               "scrub_days=%u\n",
               tv.global.tier_after_s, tv.global.tier_high_pct, tv.global.young_high_pct, tv.global.rebuild_mb_s,
               tv.global.scrub_mb_s, tv.global.scrub_days);
        printf("settles_waiting: %" PRIu64 "\n", settles_waiting);
        puts("days_to_full: unknown");
        printf("damage: %" PRIu64 " cell(s)\n", damaged_cells);
        if (rb_store >= 0) {
            char dh[32], eh[32];
            human((double)rb_bytes_done, dh, sizeof dh);
            if (rb_bytes_est > 0) {
                human((double)rb_bytes_est, eh, sizeof eh);
                printf("rebuild: store %d replacing (%s / %s)\n", rb_store, dh, eh);
            } else {
                printf("rebuild: store %d replacing (%s)\n", rb_store, dh);
            }
        } else {
            puts("rebuild: idle");
        }
        if (shrink_store >= 0)
            printf("shrink: store %d shrinking (%" PRIu64 " object(s) left)\n", shrink_store, shrink_objects_left);
        if (scrub_active_store >= 0) {
            printf("scrub: store %d scrubbing (checked=%" PRIu64 " damaged=%" PRIu64 " repaired=%" PRIu64
                   " unrepairable=%" PRIu64,
                   scrub_active_store, scrub_checked, scrub_damaged, scrub_repaired, scrub_unrepairable);
            if (have_scrub_age)
                printf(" oldest=%" PRIu64 "s", scrub_oldest_s);
            puts(")");
        } else if (have_scrub_data) {
            printf("scrub: idle (checked=%" PRIu64 " damaged=%" PRIu64 " repaired=%" PRIu64 " unrepairable=%" PRIu64,
                   scrub_checked, scrub_damaged, scrub_repaired, scrub_unrepairable);
            if (have_scrub_age)
                printf(" oldest=%" PRIu64 "s", scrub_oldest_s);
            puts(")");
        } else {
            puts("scrub: idle");
        }
        puts("stores:");
        for (size_t i = 0; i < nstores; i++) {
            const tiers_store *st = &tv.stores[i];
            const uint8_t *cur_id = st->state == TIERS_STATE_REPLACED_BY ? st->replaced_by : st->id;
            char shex[33], sb[32];
            chunk_oid_hex(cur_id, shex);
            human((double)store_bytes[i], sb, sizeof sb);
            const tierscrub_store_stats *ss = &store_scrub[i];
            if (ss->has_data) {
                uint64_t ref_s = ss->last_pass_s ? ss->last_pass_s : ss->first_pass_s;
                printf("  %zu\t%s\t%s\t%s%s\t%s%s\tdamage=%" PRIu64 "\tchecked=%" PRIu64 "\trepaired=%" PRIu64
                       "\tunrepairable=%" PRIu64,
                       i, shex, tiers_class_name(st->cls), store_state[i], st->single_copy ? " (single-copy)" : "", sb,
                       store_partial[i] ? " (partial)" : "", ss->damaged, ss->chunks_checked, ss->repaired,
                       ss->unrepairable);
                if (ref_s > 0)
                    printf("\toldest=%" PRIu64 "s", ss->oldest_age_s);
                printf("\t%s\n", st->path);
            } else {
                printf("  %zu\t%s\t%s\t%s%s\t%s%s\tdamage=0\t%s\n", i, shex, tiers_class_name(st->cls), store_state[i],
                       st->single_copy ? " (single-copy)" : "", sb, store_partial[i] ? " (partial)" : "", st->path);
            }
        }
        puts("volumes:");
        for (size_t v = 0; v < nvols; v++) {
            tiers_settings vs;
            tiers_view_settings_for(&tv, (uint32_t)v, &vs);
            int vk = gk, vm = gm;
            bool vactive = active;
            if (vs.set_mask & TSDB_TIER_SET_REDUNDANCY) {
                vk = (int)vs.k;
                vm = (int)vs.m;
                vactive = true;
            }
            bool v_under = vactive && all_sc && vm == 0;
            char vb[32];
            human((double)vol_tier_bytes[v], vb, sizeof vb);
            printf("  %zu\t%s\ttier=%s%s\tec_parts=%" PRIu64 "\tredundancy=", v, vol_paths[v], vb,
                   (vol_partial[v] || any_store_partial) ? " (partial)" : "", vol_ec_parts[v]);
            if (vactive)
                printf("%d+%d", vk, vm);
            else
                fputs("none", stdout);
            if (v_under)
                fputs("\tmargin=underneath", stdout);
            else if (vactive)
                printf("\tmargin=%d", vm - (int)n_unavail);
            else
                fputs("\tmargin=none", stdout);
            printf("\tafter=%" PRIu64 "s\thigh_pct=%u%%\n", vs.tier_after_s, vs.tier_high_pct);
            for (size_t i = 0; i < nstores; i++) {
                char vsb[32];
                human((double)vol_store_bytes[v * nstores + i], vsb, sizeof vsb);
                printf("    store %zu: %s\n", i, vsb);
            }
        }
    }

    free(vol_paths), free(store_bytes), free(store_fs_tot), free(store_fs_free), free(store_has_fs);
    free(store_partial), free(store_state), free(store_scrub), free(vol_tier_bytes), free(vol_ec_parts);
    free(vol_ec_bytes), free(vol_partial), free(vol_used_pct), free(vol_store_bytes);
    tiers_view_free(&tv);
    tier_free_paths(extra_vols, nextra);
    return 0;
#endif
}

static void requant_print_cb(void *ctx, const tsdb_requant_series_report *rep)
{
    (void)ctx;
    if (rep->skipped && rep->rows == 0)
        return;
    char lb[128];
    format_lossy_spec(&rep->setting, lb, sizeof lb);
    double pct = rep->bytes_before ? (100.0 * (double)rep->bytes_after / (double)rep->bytes_before) : 100.0;
    put_name(stdout, rep->name ? rep->name : "?");
    printf("\t%s\t%s\trows=%" PRIu64 "\t%" PRIu64 " -> %" PRIu64 " (%.1f%%)", type_names[rep->type], lb, rep->rows,
           rep->bytes_before, rep->bytes_after, pct);
    if (rep->step_or_bound > 0.0 && rep->rows > 0)
        printf("\trange=[%.6g,%.6g]\tstep/range=%.2f%%", rep->val_min, rep->val_max, rep->range_pct);
    if (rep->guard_exceeded)
        printf("\t[GUARD: >10%% of observed range]");
    putchar('\n');
}

static int cmd_requantize(const char *dir, int n, char **a)
{
    const char *series_name = NULL;
    bool all = false, dry_run = false, force = false, has_spec = false;
    tsdb_lossy spec = {0};
    for (int i = 0; i < n; i++) {
        if (strcmp(a[i], "--all") == 0) {
            all = true;
        } else if (strcmp(a[i], "--dry-run") == 0) {
            dry_run = true;
        } else if (strcmp(a[i], "--force") == 0) {
            force = true;
        } else if (strcmp(a[i], "--spec") == 0 && i + 1 < n) {
            if (!parse_lossy_spec(a[++i], &spec) || spec.mode == TSDB_LOSSY_NONE) {
                fprintf(stderr, "tsdb: requantize: invalid --spec (expected step10:E, step2:E, mantissa:M, bound:E)\n");
                return 1;
            }
            spec.from_ts = TSDB_LOSSY_TS_ALL;
            has_spec = true;
        } else if (a[i][0] == '-') {
            usage();
        } else if (!series_name) {
            series_name = a[i];
        } else {
            usage();
        }
    }
    if ((series_name != NULL) == all) {
        fprintf(stderr, "tsdb: requantize: specify either a SERIES name or --all\n");
        return 1;
    }
    uint32_t flags = 0;
    if (all)
        flags |= TSDB_REQUANT_ALL;
    if (dry_run)
        flags |= TSDB_REQUANT_DRY_RUN;
    if (force)
        flags |= TSDB_REQUANT_FORCE;

    tsdb_requant_stats st = {0};
    int rc = tsdb_requantize(dir, series_name, has_spec ? &spec : NULL, flags, requant_print_cb, NULL, &st);
    if (rc == 0 || st.series_guard_fail > 0) {
        printf("requantize%s: %" PRIu64 " series rewritten (%" PRIu64 " skipped), %" PRIu64 " parts rewritten"
               " (%" PRIu64 " ec skipped), %" PRIu64 " rows, %" PRIu64 " -> %" PRIu64 " bytes\n",
               dry_run ? " (dry-run)" : "", st.series_rewritten, st.series_skipped, st.parts_rewritten,
               st.ec_parts_skipped, st.rows_rewritten, st.bytes_before, st.bytes_after);
    }
    if (rc != 0) {
        if (st.series_guard_fail > 0 && !force)
            fprintf(stderr,
                    "tsdb: requantize: refused because %" PRIu64
                    " series had step/bound > 10%% of observed value range (pass --force to override)\n",
                    st.series_guard_fail);
        else
            fprintf(stderr, "tsdb: requantize: %s\n", tsdb_strerror(rc));
        return 1;
    }
    return 0;
}

static int cmd_tier(const char *dir, int argc, char **argv)
{
    if (argc < 1)
        return tier_usage();
    const char *verb = argv[0];
    if (strcmp(verb, "add") == 0)
        return cmd_tier_add(dir, argc - 1, argv + 1);
    if (strcmp(verb, "set") == 0)
        return cmd_tier_set(dir, argc - 1, argv + 1);
    if (strcmp(verb, "lost") == 0)
        return cmd_tier_lost(dir, argc - 1, argv + 1);
    if (strcmp(verb, "salvage") == 0)
        return cmd_tier_salvage(dir, argc - 1, argv + 1);
    if (strcmp(verb, "status") == 0)
        return cmd_tier_status(dir, argc - 1, argv + 1);
    fprintf(stderr, "tsdb: tier: unknown command '%s'\n", verb);
    return tier_usage();
}

int main(int argc, char **argv)
{
    const char *cfg_path = NULL;
    int no_config = 0;
    for (; argc > 1;) { /* leading --config FILE and --no-config */
        if (strcmp(argv[1], "--config") == 0 && argc > 2) {
            cfg_path = argv[2];
            argv[2] = argv[0];
            argv += 2, argc -= 2;
        } else if (strncmp(argv[1], "--config=", 9) == 0) {
            cfg_path = argv[1] + 9;
            argv[1] = argv[0];
            argv++, argc--;
        } else if (strcmp(argv[1], "--no-config") == 0) {
            no_config = 1;
            argv[1] = argv[0];
            argv++, argc--;
        } else {
            break;
        }
    }
    static struct cfg cfg; /* static: the argv built from it (cli_with_cfg) points into it until the process ends */
    int have_cfg = 0, cfg_tried = 0;
    if (cfg_path && !no_config) { /* a file that is named is checked whatever the command does with it */
        have_cfg = cli_cfg_load(&cfg, cfg_path, 0);
        cfg_tried = 1;
    }
    if (argc == 2 && strcmp(argv[1], "--config-keys") == 0) {
        cfg_print_markdown(stdout, cli_keys, CLI_NKEYS);
        return 0;
    }
    if (argc == 2 && strcmp(argv[1], "--check-config") == 0) {
        if (!cfg_tried)
            have_cfg = cli_cfg_load(&cfg, NULL, no_config);
        cfg_print_effective(stdout, have_cfg ? &cfg : NULL, cli_keys, CLI_NKEYS, 1, argv);
        return 0;
    }
    if (argc == 2 && (strcmp(argv[1], "--version") == 0 || strcmp(argv[1], "-V") == 0)) {
        printf("tsdb %s (build %s)\n", tsdb_version(), TSDB_BUILD_VERSION);
        return 0;
    }
    if (argc == 2 && strcmp(argv[1], "--compat") == 0) {
        char cbuf[256];
        tsdb_compat_format(cbuf, sizeof cbuf, TSDB_BUILD_VERSION);
        printf("%s\n", cbuf);
        return 0;
    }
    if (argc >= 2 && strcmp(argv[1], "disk") == 0)
        return disk_cli(argc - 1, argv + 1);
    /* `tsdb cluster VERB PEER ...`: a server's peer port, no directory. Before the argument count check:
     * `tsdb cluster` alone prints the cluster's commands, as the usage line promises. */
    if (argc >= 2 && strcmp(argv[1], "cluster") == 0) {
        if (!cfg_tried)
            have_cfg = cli_cfg_load(&cfg, NULL, no_config), cfg_tried = 1;
        if (have_cfg)
            argv = cli_with_cfg(&cfg, &argc, argv, "cluster.");
        return cluster_cli(argc - 1, argv + 1);
    }
    if (argc < 3)
        usage();
    if (strcmp(argv[1], "user") == 0) {
        int online = 0;
        for (int i = 3; i < argc; i++)
            if (strcmp(argv[i], "--server") == 0) /* `tsdb user VERB ... --server HOST:PORT`: no directory */
                online = 1;
        if (!cfg_tried)
            have_cfg = cli_cfg_load(&cfg, NULL, no_config), cfg_tried = 1;
        /* a server in the file makes `tsdb user VERB ...` the online form (no database is named "user" with one of
         * these verbs as its command: they are none of the commands on a directory) */
        for (size_t i = 0; have_cfg && !online && i < cfg.n; i++)
            online = strcmp(cfg.s[i].k->opt, "server") == 0 && is_user_verb(argv[2]);
        if (online) {
            if (have_cfg)
                argv = cli_with_cfg(&cfg, &argc, argv, "client.");
            if (cli_tls_strip(&argc, argv, 2) != 0)
                return 2;
            return user_main(NULL, argc - 2, argv + 2);
        }
    }
    if (strcmp(argv[1], "stats") == 0 &&
        (strcmp(argv[2], "series") == 0 || strcmp(argv[2], "tenants") == 0 || strcmp(argv[2], "hot") == 0)) {
        /* `tsdb stats VERB ... --server HOST:PORT`: through a running tsdbd, no directory (no database is named
         * "stats" with one of these as its command: they are none of the commands on a directory) */
        int online = 0;
        for (int i = 3; i < argc; i++)
            if (strcmp(argv[i], "--server") == 0)
                online = 1;
        if (!cfg_tried)
            have_cfg = cli_cfg_load(&cfg, NULL, no_config), cfg_tried = 1;
        for (size_t i = 0; have_cfg && !online && i < cfg.n; i++)
            online = strcmp(cfg.s[i].k->opt, "server") == 0;
        if (online) {
            if (have_cfg)
                argv = cli_with_cfg(&cfg, &argc, argv, "client.");
            if (cli_tls_strip(&argc, argv, 3) != 0)
                return 2;
            const char *server = NULL, *login = NULL, *pwfile = NULL;
            char **rest = malloc((size_t)argc * sizeof *rest);
            int nr = 0;
            if (!rest)
                die("stats", TSDB_ERR_NOMEM);
            for (int i = 3; i < argc; i++) {
                if (strcmp(argv[i], "--server") == 0 && i + 1 < argc)
                    server = argv[++i];
                else if (strcmp(argv[i], "--login") == 0 && i + 1 < argc)
                    login = argv[++i];
                else if ((strcmp(argv[i], "--login-password-file") == 0 || strcmp(argv[i], "--password-file") == 0) &&
                         i + 1 < argc)
                    pwfile = argv[++i];
                else if (strncmp(argv[i], "--password", 10) == 0 && strcmp(argv[i], "--password-file") != 0) {
                    fprintf(stderr, "tsdb: a password is never taken from the command line (ps shows it to every "
                                    "user):\n      use --login-password-file FILE, TSDB_LOGIN_PASSWORD or the "
                                    "prompt\n");
                    return 2;
                } else
                    rest[nr++] = argv[i];
            }
            if (!server || (pwfile && !login))
                usage();
            int rc = stats_online(server, login, pwfile, argv[2], nr, rest);
            free(rest);
            return rc;
        }
    }
    if (strcmp(argv[1], "import") == 0) {
        /* `tsdb import --server HOST:PORT[,...] ...` or `tsdb import --check [FILE]`: no directory. */
        int online = 0, check_only = 0, has_pwfile = 0;
        for (int i = 2; i < argc; i++) {
            if (strcmp(argv[i], "--server") == 0 || strncmp(argv[i], "--server=", 9) == 0)
                online = 1;
            else if (strcmp(argv[i], "--check") == 0)
                check_only = 1;
            else if (strcmp(argv[i], "--password-file") == 0 || strncmp(argv[i], "--password-file=", 16) == 0)
                has_pwfile = 1;
        }
        if (online || check_only) {
            if (online) {
                if (!cfg_tried)
                    have_cfg = cli_cfg_load(&cfg, NULL, no_config), cfg_tried = 1;
                if (have_cfg) {
                    int cli_argc = argc;
                    argv = cli_with_cfg(&cfg, &argc, argv, "client.");
                    /* cfg_args only suppresses --login-password-file when that exact name is on argv; strip an
                     * appended config --login-password-file if the caller explicitly passed --password-file. */
                    if (has_pwfile) {
                        int w = cli_argc;
                        for (int i = cli_argc; i < argc; i++) {
                            if (strcmp(argv[i], "--login-password-file") == 0 && i + 1 < argc) {
                                i++;
                                continue;
                            }
                            if (strncmp(argv[i], "--login-password-file=", 22) == 0)
                                continue;
                            argv[w++] = argv[i];
                        }
                        argv[argc = w] = NULL;
                    }
                }
            }
            FILE *csv = NULL;
            int st = dump_import_main(NULL, argc - 2, argv + 2, &csv);
            if (csv && csv != stdin)
                fclose(csv);
            return st < 0 ? 1 : st;
        }
    }
    if (strcmp(argv[1], "create") == 0 || strcmp(argv[1], "lossy") == 0 || strcmp(argv[1], "summarize") == 0 ||
        strcmp(argv[1], "query") == 0 || strcmp(argv[1], "latest") == 0) {
        int online = 0, has_pwfile = 0;
        for (int i = 2; i < argc; i++) {
            if (strcmp(argv[i], "--server") == 0 || strncmp(argv[i], "--server=", 9) == 0)
                online = 1;
            if (strcmp(argv[i], "--password-file") == 0 || strncmp(argv[i], "--password-file=", 16) == 0)
                has_pwfile = 1;
        }
        if (online) {
            if (!cfg_tried)
                have_cfg = cli_cfg_load(&cfg, NULL, no_config), cfg_tried = 1;
            if (have_cfg) {
                int cli_argc = argc;
                argv = cli_with_cfg(&cfg, &argc, argv, "client.");
                if (has_pwfile) {
                    int w = cli_argc;
                    for (int i = cli_argc; i < argc; i++) {
                        if (strcmp(argv[i], "--login-password-file") == 0 && i + 1 < argc) {
                            i++;
                            continue;
                        }
                        if (strncmp(argv[i], "--login-password-file=", 22) == 0)
                            continue;
                        argv[w++] = argv[i];
                    }
                    argv[argc = w] = NULL;
                }
            }
            if (cli_tls_strip(&argc, argv, 2) != 0)
                return 2;
            const char *server = NULL, *login = NULL, *pwfile = NULL;
            char **rest = malloc((size_t)argc * sizeof *rest);
            int nr = 0;
            if (!rest)
                die(argv[1], TSDB_ERR_NOMEM);
            for (int i = 2; i < argc; i++) {
                if (strcmp(argv[i], "--server") == 0 && i + 1 < argc)
                    server = argv[++i];
                else if (strncmp(argv[i], "--server=", 9) == 0 && argv[i][9])
                    server = argv[i] + 9;
                else if (strcmp(argv[i], "--login") == 0 && i + 1 < argc)
                    login = argv[++i];
                else if (strncmp(argv[i], "--login=", 8) == 0 && argv[i][8])
                    login = argv[i] + 8;
                else if ((strcmp(argv[i], "--login-password-file") == 0 || strcmp(argv[i], "--password-file") == 0) &&
                         i + 1 < argc)
                    pwfile = argv[++i];
                else if (strncmp(argv[i], "--login-password-file=", 22) == 0 && argv[i][22])
                    pwfile = argv[i] + 22;
                else if (strncmp(argv[i], "--password-file=", 16) == 0 && argv[i][16])
                    pwfile = argv[i] + 16;
                else if (strncmp(argv[i], "--password", 10) == 0 && strcmp(argv[i], "--password-file") != 0 &&
                         strncmp(argv[i], "--password-file=", 16) != 0) {
                    fprintf(stderr, "tsdb: a password is never taken from the command line (ps shows it to every "
                                    "user):\n      use --login-password-file FILE, TSDB_LOGIN_PASSWORD or the "
                                    "prompt\n");
                    free(rest);
                    return 2;
                } else
                    rest[nr++] = argv[i];
            }
            if (!server || (pwfile && !login))
                usage();
            int rc;
            if (strcmp(argv[1], "create") == 0) {
                rc = create_online(server, login, pwfile, nr, rest);
            } else if (strcmp(argv[1], "lossy") == 0) {
                rc = lossy_online(server, login, pwfile, nr, rest);
            } else if (strcmp(argv[1], "summarize") == 0) {
                rc = summarize_online(server, login, pwfile, nr, rest);
            } else {
                tsdbc *c;
                rc = cli_connect(server, login, pwfile, &c);
                if (rc)
                    exit(rc);
                rc = strcmp(argv[1], "query") == 0 ? cmd_query_impl(NULL, c, nr, rest)
                                                   : cmd_latest_impl(NULL, c, nr, rest);
                tsdbc_close(c);
            }
            free(rest);
            return rc;
        }
    }
    const char *dir = argv[1], *cmd = argv[2];
    drop_root(dir); /* before anything in dir is opened, by every command */
    if (strcmp(cmd, "volume") == 0 && argc >= 4 && strcmp(argv[3], "diverged") == 0) {
        /* without opening the database: a DIVERGED volume would be refused, and --clear needs the writer stopped */
        bool clear = false;
        const char *path = dir;
        for (int i = 4; i < argc; i++) {
            if (strcmp(argv[i], "--clear") == 0)
                clear = true;
            else if (argv[i][0] != '-' && path == dir)
                path = argv[i];
            else
                usage();
        }
        if (path != dir) {
            if (check_volume_of_dir(dir, path) != 0)
                return 1;
            drop_root(path);
        }
        int rc = clear ? ec_unsettle_diverged_cli(dir, path, stdout) : ecdiverge_cli(path, false, stdout);
        if (rc < 0)
            die(path, rc);
        return 0;
    }
    if (strcmp(cmd, "volume") == 0 && argc == 5 && strcmp(argv[3], "add") == 0) {
        /* without opening the database: a running tsdbd holds its lock, and opens the volume when a
         * request first names it */
        uint32_t index;
        int rc = tsdb_volume_add_dir(dir, argv[4], &index);
        if (rc == TSDB_ERR_INVALID && argv[4][0] != '/')
            fprintf(stderr, "tsdb: %s: a volume path must be absolute\n", argv[4]);
        if (rc)
            die(argv[4], rc);
        printf("%u\t%s\n", index, argv[4]);
        return 0;
    }
    if (strcmp(cmd, "volume") == 0 && (argc != 4 || strcmp(argv[3], "list") != 0))
        usage();
    if (strcmp(cmd, "requantize") == 0)
        return cmd_requantize(dir, argc - 3, argv + 3);
    if (strcmp(cmd, "tier") == 0)
        return cmd_tier(dir, argc - 3, argv + 3);
    if (strcmp(cmd, "user") == 0)
        return user_main(dir, argc - 3, argv + 3); /* USERS only: the engine is not opened */
    if (strcmp(cmd, "export") == 0)
        return dump_export_main(dir, argc - 3, argv + 3);
    FILE *csv = stdin;
    if (strcmp(cmd, "import") == 0) {
        int st = dump_import_main(dir, argc - 3, argv + 3, &csv);
        if (st >= 0)
            return st;
        if (!csv) {
            fprintf(stderr, "tsdb: import: %s\n", strerror(errno));
            return 1;
        }
    }
    bool writes = strcmp(cmd, "insert") == 0 || strcmp(cmd, "import") == 0 || strcmp(cmd, "optimize") == 0 ||
                  strcmp(cmd, "drop-before") == 0 || strcmp(cmd, "create") == 0 || strcmp(cmd, "delete") == 0 ||
                  (strcmp(cmd, "retention") == 0 && argc > 4) ||
                  (strcmp(cmd, "lossy") == 0 && argc > 4 &&
                   !(argc >= 5 && strcmp(argv[3], "rule") == 0 && strcmp(argv[4], "list") == 0)) ||
                  (strcmp(cmd, "summarize") == 0 && argc > 3 &&
                   (strcmp(argv[3], "set") == 0 ||
                    (argc > 4 && strcmp(argv[3], "rule") == 0 &&
                     (strcmp(argv[4], "add") == 0 || strcmp(argv[4], "drop") == 0)))) ||
                  (strcmp(cmd, "feed") == 0 && argc > 3 && strcmp(argv[3], "info") != 0 &&
                   !(argc >= 5 && strcmp(argv[3], "slot") == 0 && strcmp(argv[4], "list") == 0));
    tsdb_options o;
    tsdb_options_init(&o);
    o.read_only = !writes;
    o.merge_threads = 0; /* a short-lived process: merging happens in optimize or in the long-running writer */
    o.create_volumes = 0; /* volumes are added by "volume add", as for tsdbd */
    o.stats = 0;          /* "stats" settles the sweeper once; every other verb never starts it */
    o.stats_sweep_mb_s = -1; /* a one-shot walk of the indexes: no cap */
    if (strcmp(cmd, "stats") == 0 && argc >= 4 && strcmp(argv[3], "tenants") == 0) {
        tenant_args(argc, argv);
        o.tenants = tenant_list;
        o.ntenants = tenant_n;
    }
    if (!writes && access(dir, F_OK) != 0) {
        fprintf(stderr, "tsdb: %s does not exist\n", dir);
        return 1;
    }
    tsdb *db;
    int rc = tsdb_open(dir, &o, &db);
    if (rc)
        die(dir, rc);
    int ret = 0;
    if (strcmp(cmd, "insert") == 0) {
        if (argc < 4)
            usage();
        ret = cmd_import(db, argv[3], stdin);
    } else if (strcmp(cmd, "import") == 0) {
        ret = cmd_import(db, NULL, csv);
        if (csv != stdin)
            fclose(csv); /* the cookie stream of dump_import_main frees its read-ahead buffer */
    } else if (strcmp(cmd, "query") == 0) {
        ret = cmd_query(db, argc - 3, argv + 3);
    } else if (strcmp(cmd, "create") == 0) {
        const char *name = NULL, *path = NULL;
        int type = TSDB_FLOAT32;
        uint32_t sflags = 0;
        bool has_lossy = false;
        tsdb_lossy lcfg = {0};
        for (int i = 3; i < argc; i++) {
            if (strcmp(argv[i], "--type") == 0 && i + 1 < argc) {
                if ((type = parse_type(argv[++i])) < 0)
                    usage();
            } else if (strcmp(argv[i], "--unique-ts") == 0) {
                sflags |= TSDB_SERIES_UNIQUE_TS;
            } else if (strcmp(argv[i], "--lossy") == 0 && i + 1 < argc) {
                if (!parse_lossy_spec(argv[++i], &lcfg))
                    usage();
                has_lossy = true;
            } else if (!name) {
                name = argv[i];
            } else if (!path) {
                path = argv[i];
            } else {
                usage();
            }
        }
        if (!name)
            usage();
        tsdb_sid id;
        rc = has_lossy ? tsdb_series_create_lossy(db, name, (tsdb_type)type, path, sflags, &lcfg, &id)
                       : tsdb_series_create_ex(db, name, (tsdb_type)type, path, sflags, &id);
        if (rc != 0)
            die(name, rc);
        printf("%" PRIu64 "\t", id);
        put_name(stdout, name);
        printf("\t%s\t", type_names[type]);
        put_name(stdout, tsdb_series_path(db, id));
        if (has_lossy && lcfg.mode != TSDB_LOSSY_NONE) {
            char lb[128];
            format_lossy_spec(&lcfg, lb, sizeof lb);
            printf("\t%s", lb);
        }
        putchar('\n');
    } else if (strcmp(cmd, "summarize") == 0) {
        rc = summarize_exec(db, NULL, argc - 3, argv + 3);
        tsdb_close(db);
        return rc;
    } else if (strcmp(cmd, "lossy") == 0) {
        if (argc < 4)
            usage();
        if (strcmp(argv[3], "rule") == 0) {
            rc = lossy_rule_exec(db, NULL, argc - 4, argv + 4);
            tsdb_close(db);
            return rc;
        }
        tsdb_sid id;
        if ((rc = tsdb_series_lookup(db, argv[3], &id)) != 0)
            die(argv[3], rc);
        if (argc >= 5) {
            tsdb_lossy lcfg;
            if (!parse_lossy_spec(argv[4], &lcfg))
                usage();
            lcfg.from_ts = TSDB_LOSSY_TS_NOW;
            for (int i = 5; i < argc; i++) {
                if (strcmp(argv[i], "--from") == 0 && i + 1 < argc) {
                    if (!parse_time(argv[++i], &lcfg.from_ts))
                        usage();
                } else {
                    usage();
                }
            }
            int64_t eff = 0;
            if ((rc = tsdb_series_set_lossy(db, id, &lcfg, &eff)) != 0)
                die(argv[3], rc);
            char lb[128], tb[40];
            format_lossy_spec(&lcfg, lb, sizeof lb);
            format_time(eff, tb, sizeof tb);
            printf("%s\t%s\tfrom %s\n", argv[3], lb, tb);
        } else {
            tsdb_lossy cur;
            if ((rc = tsdb_series_lossy(db, id, &cur)) != 0)
                die(argv[3], rc);
            char lb[128];
            format_lossy_spec(&cur, lb, sizeof lb);
            printf("%s\t%s\n", argv[3], lb);
            tsdb_lossy hist[TSDB_LOSSY_HISTORY_MAX];
            size_t cnt = 0;
            if ((rc = tsdb_series_lossy_history(db, id, hist, TSDB_LOSSY_HISTORY_MAX, &cnt)) != 0)
                die(argv[3], rc);
            for (size_t i = 0; i < cnt; i++) {
                char hb[128], tb[40];
                format_lossy_spec(&hist[i], hb, sizeof hb);
                if (hist[i].from_ts == INT64_MIN)
                    snprintf(tb, sizeof tb, "all");
                else
                    format_time(hist[i].from_ts, tb, sizeof tb);
                printf("  [%zu]\tfrom %s\t%s\n", i, tb, hb);
            }
        }
    } else if (strcmp(cmd, "series") == 0) {
        rc = tsdb_series_foreach(db, print_series, db);
        if (rc)
            die("series", rc);
    } else if (strcmp(cmd, "volume") == 0) {
        for (uint32_t i = 0; i < tsdb_volume_count(db); i++)
            printf("%u\t%s\n", i, tsdb_volume_path(db, i));
    } else if (strcmp(cmd, "latest") == 0) {
        rc = cmd_latest(db, argc - 3, argv + 3);
        if (rc)
            ret = rc;
    } else if (strcmp(cmd, "stats") == 0 && argc >= 4 && strcmp(argv[3], "series") == 0) {
        rc = cmd_stats_series(db, argc - 4, argv + 4);
    } else if (strcmp(cmd, "stats") == 0 && argc >= 4 && strcmp(argv[3], "tenants") == 0) {
        rc = cmd_stats_tenants(db);
    } else if (strcmp(cmd, "stats") == 0 && argc >= 4 && strcmp(argv[3], "hot") == 0) {
        rc = cmd_stats_hot(db, argc - 4, argv + 4);
    } else if (strcmp(cmd, "stats") == 0) {
        rc = cmd_stats(db);
    } else if (strcmp(cmd, "parts") == 0) {
        tsdb_foreach_part(db, print_part, NULL);
    } else if (strcmp(cmd, "optimize") == 0) {
        double t0 = now_s();
        if ((rc = tsdb_optimize(db)) != 0)
            die("optimize", rc);
        fprintf(stderr, "optimized in %.2f s\n", now_s() - t0);
    } else if (strcmp(cmd, "drop-before") == 0) {
        int64_t t;
        if (argc < 4 || !parse_time(argv[3], &t))
            usage();
        if ((rc = tsdb_drop_before(db, t)) != 0)
            die("drop-before", rc);
    } else if (strcmp(cmd, "delete") == 0) {
        int64_t a, b;
        tsdb_sid id;
        if (argc != 6 || !parse_time(argv[4], &a) || !parse_time(argv[5], &b))
            usage();
        if ((rc = tsdb_series_lookup(db, argv[3], &id)) != 0 || (rc = tsdb_delete_range(db, id, a, b)) != 0)
            die(argv[3], rc);
    } else if (strcmp(cmd, "feed") == 0) {
        ret = cmd_feed(db, argc - 3, argv + 3);
    } else if (strcmp(cmd, "retention") == 0) {
        if (argc < 4)
            usage();
        if (strcmp(argv[3], "--all") == 0) {
            int64_t limit = 0;
            if (argc > 5 || (argc == 5 && strcmp(argv[4], "off") != 0 &&
                             (!parse_interval(argv[4], &limit) || limit <= 0)))
                usage();
            if (argc == 5 && (rc = tsdb_set_retention_all(db, limit)) != 0)
                die("--all", rc);
            if ((rc = tsdb_get_retention_default(db, &limit)) != 0)
                die("--all", rc);
            if (limit)
                printf("--all\t%" PRId64 " ms\n", limit);
            else
                printf("--all\toff\n");
        } else if (strcmp(argv[3], "--list") == 0) {
            int64_t limit = 0;
            if (argc < 6 || (strcmp(argv[4], "off") != 0 && (!parse_interval(argv[4], &limit) || limit <= 0)))
                usage();
            size_t n = (size_t)(argc - 5);
            tsdb_sid *ids = malloc(n * sizeof *ids);
            if (!ids)
                die("retention", TSDB_ERR_NOMEM);
            for (size_t i = 0; i < n; i++) {
                if ((rc = tsdb_series_lookup(db, argv[5 + (int)i], &ids[i])) != 0) {
                    free(ids);
                    die(argv[5 + (int)i], rc);
                }
            }
            rc = tsdb_set_retention_multi(db, ids, n, limit);
            free(ids);
            if (rc != 0)
                die("--list", rc);
            for (size_t i = 0; i < n; i++) {
                if (limit)
                    printf("%s\t%" PRId64 " ms\n", argv[5 + (int)i], limit);
                else
                    printf("%s\toff\n", argv[5 + (int)i]);
            }
        } else {
            tsdb_sid id;
            int64_t limit = 0;
            if (argc > 5 || (argc == 5 && strcmp(argv[4], "off") != 0 &&
                             (!parse_interval(argv[4], &limit) || limit <= 0)))
                usage();
            if ((rc = tsdb_series_lookup(db, argv[3], &id)) != 0)
                die(argv[3], rc);
            if (argc == 5 && (rc = tsdb_set_retention(db, id, limit)) != 0)
                die(argv[3], rc);
            if ((rc = tsdb_get_retention(db, id, &limit)) != 0)
                die(argv[3], rc);
            if (limit)
                printf("%s\t%" PRId64 " ms\n", argv[3], limit);
            else
                printf("%s\toff\n", argv[3]);
        }
    } else {
        usage();
    }
    if ((rc = tsdb_close(db)) != 0)
        die("close", rc);
    return ret;
}
