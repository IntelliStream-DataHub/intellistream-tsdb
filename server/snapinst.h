/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * The disk side of a snapshot's install (R4 plan D5, D6): a volume's directory swapped for the one received into
 * v<N>.snap/ (server/snapinst.c).
 */
#ifndef TSDB_SNAPINST_H
#define TSDB_SNAPINST_H

#include <stdint.h>

/* At the start of cvolfs_prepare (the manager's thread, before anything of v<N> is looked at): finishes or undoes what
 * a crash left of an install of volume `number` under `root` (v<N>.snap/, a swap half done). 0 to go on, -1 to refuse
 * the volume (a line said why). */
int snapinst_leftovers(const char *root, uint32_t number);

/* The fence in the REPL of <root>/v<number>, for a volume that is not open; 0 when there is none that can be read */
uint64_t snapinst_fence(const char *root, uint32_t number);

struct repld_end;
/* Cached on-disk inspection of an unopened/refused volume <root>/v<number>, scanned once on the snapshot worker
 * thread (never on a peerlink I/O thread) and invalidated whenever the volume opens, installs, or its rid/REPL
 * state changes. */
struct snapinst_disk_info {
    int have;          /* 1: REPL present and read, 0: no REPL, <0: REPL read error */
    int unsure;        /* 1: REPL slot unsure */
    int wal_rc;        /* 0: WAL/FNO scanned cleanly, != 0: unreadable/corrupt */
    uint64_t rid;      /* REPL instance_id */
    uint64_t open_gen; /* REPL open_gen */
    uint64_t fence;    /* REPL fence */
    uint64_t floor;    /* REPL floor */
    uint64_t pos;      /* scanned log_end (valid when have == 1 && !unsure && wal_rc == 0) */
    uint64_t epoch;    /* epoch of pos */
};
void snapinst_disk_inspect(const char *root, uint32_t number, struct snapinst_disk_info *out);
void snapinst_disk_end_from_info(const struct snapinst_disk_info *info, uint64_t p_epoch, struct repld_end *out);

/* What an install did (STATUS, the log, tests) */
struct snapinst_result {
    int installed, stale;      /* swapped in; refused: fenced above the snapshot's epoch, or P at or below the log end
                                * the stopped driver left */
    int unknown_end;           /* stale because the on-disk log end could not be determined */
    int taken;                 /* not installed, and staged removed (or left with its SNAPDONE for snap_leftovers)
                                * before the volume went back: the caller never removes it */
    uint64_t keep_fence;       /* the old REPL's fence (0: none) */
    uint64_t fence, open_gen;  /* the installed REPL's */
};
/* rsnap's worker, a complete copy in `staged` (<root>/v<N>.snap, every file synced) of P = p in epoch p_epoch: the
 * volume closed through cvol_install, the old REPL read, snap_install, the volume handed back to be opened. `cached`
 * (may be NULL) is an earlier worker-thread disk inspection reused when !had_engine and REPL is unchanged. 0
 * installed, 1 refused (fenced above p_epoch, or P <= the stopped driver's log end), CVOL_NOT_TAKEN (not the manager's
 * volume), or a TSDB_ERR_* of the install. */
int snapinst_install(const char *root, uint32_t number, const char *staged, uint64_t p, uint64_t p_epoch,
                     const struct snapinst_disk_info *cached, struct snapinst_result *out);

/* Test hook snapleftoversrace (nothing without it): the worker, about to remove a copy whose volume has gone back already
 * (which only the mutant snapdropafter does), waits until the volume's prepare has seen that copy, 10 s at most. */
void snapinst_race_wait(void);

/* Active snapshot install progress (server/snapinst.c; HBS_PROGRESS, R14). */
struct snapinst_progress {
    uint32_t volume;
    uint64_t bytes_done;
    uint64_t bytes_total;
    uint64_t started_ms;       /* Unix epoch ms */
    uint64_t last_progress_ms; /* Unix epoch ms */
};
/* Lock-safe getter (leaf mutex, no I/O). Returns entries written (<= cap). */
uint32_t snapinst_get_progress(struct snapinst_progress *out, uint32_t cap);
void snapinst_progress_begin(uint32_t volume, uint64_t bytes_total, uint64_t started_ms);
void snapinst_progress_update(uint32_t volume, uint64_t bytes_done);
void snapinst_progress_touch(uint32_t volume);
void snapinst_progress_end(uint32_t volume);

#endif
