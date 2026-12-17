/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Backup cut of a volume at commit point P (v0.11.0 P3; docs/design-cluster-data.md E42, §14.3).
 *
 * Builds a crash-consistent hard-linked cut of a volume into `<vol_dir>.bk-<backup_id>.tmp/` on the same
 * filesystem (zero data copied for parts and closed WAL segments), writes a checksummed `CUT` manifest,
 * fsyncs `CUT` and the `.tmp` dir, atomically renames `<vol_dir>.bk-<backup_id>.tmp` -> `<vol_dir>.bk-<backup_id>`,
 * and fsyncs the parent dir.
 *
 * Reuses src/snapshot.c's cut and lock-barrier discipline (flush_lock > publish_lock > db->lock > buf_lock for
 * memory-only capture, then each dictionary lock taken alone after release: zero new lock-order edges, no locks
 * held across I/O).
 *
 * Internal: engine and tsdbd only, never exported from libtsdb.so.
 * Builds with and without TSDB_EC (the embedded crates copy every .c file of src/).
 */
#ifndef TSDB_BKCUT_H
#define TSDB_BKCUT_H

#include <limits.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#include "snapshot.h"

struct eng;

#define BK_CUT_MAN "CUT"
#define BK_CUT_VERSION 1u
#define BK_CUT_XXH_MAX (16ULL << 20) /* .part files <= 16 MiB are hashed; metadata/dict/WAL/.ec always hashed */
#define BK_RETRY TSDB_ERR_UNAVAILABLE

enum bk_file_kind {
    BK_FILE_PART = 1,
    BK_FILE_EC = 2,
    BK_FILE_WAL = 3,
    BK_FILE_DICT = 4,
    BK_FILE_FNO = 5,
    BK_FILE_MANIFEST = 6,
    BK_FILE_META = 7,
    BK_FILE_RSTATE = 8,
    BK_FILE_PPOS = 9,
    BK_FILE_CLOCK = 10,
};

enum {
    BK_FF_XXH64 = 1u << 0,    /* xxh64 field holds the file's xxh64 (seed 0) */
    BK_FF_HARDLINK = 1u << 1, /* file was hard-linked from live volume (zero data copied) */
};

/* Caller zeroes before calling bk_cut, optionally setting `hist`/`nhist` or `epoch`. */
struct bk_cut_info {
    /* in (optional): leader epoch history ascending by first (same as struct snap_info), or direct epoch hint */
    const struct snap_epoch *hist;
    size_t nhist;
    uint64_t epoch; /* in (optional hint) / out: epoch at P */
    /* out */
    uint64_t backup_id;
    uint64_t p;        /* commit point P (0: empty volume) */
    uint64_t p_seq;    /* WAL segment holding P (0: none) */
    uint64_t s_seq;    /* oldest WAL segment in the cut (0: none) */
    uint64_t s_first;  /* first position of s_seq (0: none) */
    uint64_t done;     /* RSTATE.done at P (0 on standalone) */
    size_t nparts;     /* young .part files linked */
    size_t nec;        /* settled .ec files linked */
    size_t nsegs;      /* WAL segments included */
    size_t nfiles;     /* total entries in CUT manifest */
    uint64_t bytes;    /* total bytes across files in CUT */
    unsigned retries;  /* internal retries due to concurrent flush/merge/in-flight publish */
    char path[PATH_MAX]; /* final cut directory <vol_dir>.bk-<id> */
};

struct bk_cut_file {
    char name[128];
    uint8_t kind;   /* enum bk_file_kind */
    uint32_t flags; /* BK_FF_* */
    uint64_t size;
    uint64_t xxh64;
    uint64_t ppos;  /* PPOS record at cut on an EC cluster volume, 0 elsewhere */
};

struct bk_cut_man {
    uint32_t version;
    uint32_t flags;
    uint64_t backup_id;
    int64_t volume;     /* META volume=, -1 if none */
    uint8_t uuid[16];   /* META volume_uuid=/vuuid=, zeros if none */
    uint64_t p;
    uint64_t epoch;
    uint64_t p_seq;
    uint64_t s_seq;
    uint64_t s_first;
    uint64_t done;
    struct bk_cut_file *files;
    size_t nfiles;
};

/* Builds a crash-consistent hard-linked cut of `db` at commit point P into `<vol_dir>.bk-<backup_id>.tmp/`,
 * writes checksummed `CUT`, fsyncs `CUT` and the `.tmp` dir, atomically renames to `<vol_dir>.bk-<backup_id>`,
 * and fsyncs the parent dir. If `vol_dir` is NULL, uses `db->dir`. Safe to call on a background worker thread;
 * never holds engine locks across I/O and adds no new lock-order edge. */
int bk_cut(struct eng *db, const char *vol_dir, uint64_t backup_id, struct bk_cut_info *out);

/* Removes `<vol_dir>.bk-<backup_id>/` (and any `<vol_dir>.bk-<backup_id>.tmp/`) cleanly and fsyncs parent dir. */
int bk_release(const char *vol_dir, uint64_t backup_id);

/* Removes any leftover `<vol_name>.bk-<decimal id>` and `<vol_name>.bk-<decimal id>.tmp` directories under
 * `parent_dir` (the names bk_cut makes, parsed to the end: `<vol_name>.bk-old` or a hand-made copy stays), fsyncs
 * `parent_dir`, and logs a clear line for what was cleaned. Called by tsdbd's volume manager for its own
 * `v<N>.bkwork` cuts, never by an engine open: a database's neighbours are not the engine's to delete. */
int bk_cleanup_stale(const char *parent_dir, const char *vol_name);

/* Removes every `v<u32>.bkwork.bk-<u64>[.tmp]` directory under `parent_dir` whatever volume it names (parsed to the end;
 * `v77.bkwork.bk-old` stays), except those for which `keep(volume, backup_id, ctx)` is true (a running cut), and fsyncs
 * `parent_dir`. A crash during a cut leaves hard links to every part: when the replica is moved while the server is
 * down, no open of that volume comes back to remove them and the space stays allocated. */
typedef int (*bk_keep_fn)(uint32_t volume, uint64_t backup_id, void *ctx);
int bk_sweep_orphan_cuts(const char *parent_dir, bk_keep_fn keep, void *ctx);

/* Reads and validates `<cut_dir>/CUT` (magic, version, checksum, file names/kinds, no duplicates). */
int bk_cut_man_read(const char *cut_dir, struct bk_cut_man *m);
void bk_cut_man_free(struct bk_cut_man *m);

/* Verifies that every file listed in `<cut_dir>/CUT` exists as a regular file (O_NOFOLLOW), matches size and
 * (when BK_FF_XXH64 is set) xxh64, and that no unexpected file exists in `cut_dir`. If `out_man` is non-NULL,
 * populates it on success (caller frees with bk_cut_man_free). */
int bk_cut_verify(const char *cut_dir, struct bk_cut_man *out_man);

/* Test hooks (tests/test_bkcut.c): called with no engine locks held. */
enum {
    BK_AT_CUT = 1,       /* right after cut locks released (P and parts captured) */
    BK_AT_PART = 2,      /* before linking each part (`arg` = part name) */
    BK_AT_LINKED = 3,    /* after all parts linked */
    BK_AT_DICTS = 4,     /* after dictionaries copied */
    BK_AT_WAL = 5,       /* after WAL segments linked/copied */
    BK_AT_META = 6,      /* after FNO/MANIFEST/META/RSTATE/PPOS written */
    BK_AT_CUT_FILE = 7,  /* after CUT written and renamed inside .tmp, before .tmp dir fsync */
    BK_AT_DIRSYNC = 8,   /* after .tmp dir fsync, before atomic rename to final */
    BK_AT_RENAMED = 9,   /* after rename .tmp -> final, before parent dir fsync */
    BK_AT_DONE = 10,     /* after parent dir fsync */
    BK_AT_REL_PRE = 11,  /* inside bk_release before removing files */
    BK_AT_REL_POST = 12, /* inside bk_release after rmdir, before parent dir fsync */
};
extern void (*bk_test_hook)(struct eng *db, int at, const char *arg);

/* Called inside the cut under flush_lock and publish_lock (same contract as snap_test_cut). */
extern void (*bk_test_cut)(struct eng *db, uint64_t p, const char (*parts)[96], size_t nparts);

/* Planted bugs (tests/test_bkcut.c --mutant NAME, or TSDB_BKCUT_MUTANT=NAME). */
enum bk_mutant {
    BK_MUT_NONE = 0,
    BK_MUT_NOLINK, /* cutnolink: records file list via symlinks without hard-linking */
    BK_MUT_PASTP,  /* cutpastp: lists parts after cut locks and copies WAL segment past P */
};
extern int bk_mutant;
int bk_mutant_parse(const char *name);
void bk_env_init(void);

#endif
