/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * The follower's stage workers (server/repld.c; docs/design-cluster-data.md 15.6: a disk is a fault domain).
 *
 * A bulk file of a COMMIT is received into memory and staged (written, fdatasynced, renamed, the directory fsynced) by
 * a worker of a bounded pool, so the link thread that receives the bytes never waits on a disk. One pool per DISK
 * (the root directory that holds the volume's v<N>): its own queue, workers, job and byte bounds. A disk that hangs
 * fills only its own pool, and the files of volumes on the other disks are staged as before; with one pool for the
 * process, 32 workers stuck in write or fdatasync on one dead disk left every healthy volume's COMMIT files queued
 * behind them, unstaged and with their FETCH suppressed, until the disk answered or the server restarted.
 *
 * When the pool of a disk is full the link thread waits a bounded time for room and then gets STAGEPOOL_FULL (the file
 * is refused, the replica FETCHes it later); while a pool has been found full the next refusals are at once, so a
 * dead disk does not hold the link thread for the files of the healthy ones. Never staged inline on the link thread.
 *
 * Bounds are PER DISK (32 workers, 1024 jobs, 512 MB of queued files): a server with D disks can hold D times that.
 * A file above the server's spill size (16 MB, server/repld.c) is not in memory: it is written to a spill file as it
 * arrives and renamed in place (replica_stage_spilled: fdatasync, directory fsync) by the link thread itself, outside
 * this pool, so a disk that hangs there still holds the bulk link of its peer (older than the pool, not changed by it).
 * A file the pool cannot take at all (STAGEPOOL_NOPOOL: stopping, no memory, larger than the byte bound) is staged
 * inline too.
 *
 * Lock order: the pool mutex is a strict leaf: never held across ops->run, ops->done or any I/O.
 */
#ifndef TSDB_STAGEPOOL_H
#define TSDB_STAGEPOOL_H

#include <stddef.h>
#include <stdint.h>

struct stagepool_ops {
    /* stages the file: runs on a worker of the volume's disk pool, with no pool lock held */
    void (*run)(void *ctx, uint32_t volume, const char *name, const uint8_t *buf, size_t total);
    /* after the job has left the pool (stagepool_inflight no longer finds it): wakes the volume, gives back ctx */
    void (*done)(void *ctx);
};

enum { STAGEPOOL_QUEUED = 0, STAGEPOOL_NOPOOL = -1 /* stopping or no memory: the caller stages inline */,
       STAGEPOOL_FULL = -2 /* the disk's pool is full: refuse the file */ };

/* Takes buf (malloc'ed) on STAGEPOOL_QUEUED only; the pool frees it after ops->run. `disk` names the disk (any
 * string that is equal for equal disks). */
int stagepool_enqueue(const struct stagepool_ops *ops, const char *disk, void *ctx, uint32_t volume, const char *name,
                      uint8_t *buf, size_t total);
/* whether a job of that volume and file name is queued or running (any disk) */
int stagepool_inflight(uint32_t volume, const char *name);
/* waits until no job of the volume is queued or running */
void stagepool_drain_vol(uint32_t volume);
/* runs the queued jobs, joins the workers and forgets the pools; enqueue works again afterwards */
void stagepool_stop(void);

/* tests (tests/test_stagepool.c): workers per pool, how long a full pool is waited for, a job bound (0: unchanged) */
void stagepool_test_config(int workers, int wait_ms, size_t max_jobs);
/* tests: the byte bound (0: unchanged; default 512 MB per pool) and how long a pool found full refuses at once (ms) */
void stagepool_test_limits(size_t max_bytes, int hold_ms);
/* tests: called by stagepool_inflight at each running job it looks at, before it reads the job (NULL: none) */
void stagepool_test_on_active(void (*fn)(void));
enum {
    STAGEPOOL_MUT_NONE = 0,
    STAGEPOOL_MUT_ONEPOOL,     /* every disk shares one pool: the bug this file removed */
    STAGEPOOL_MUT_NOSIGNAL,    /* a finished job does not tell the waiters that there is room */
    STAGEPOOL_MUT_DRAINACTIVE, /* drain does not wait for the jobs that are running */
    STAGEPOOL_MUT_NOBYTES,     /* no bound on bytes */
    STAGEPOOL_MUT_NOGIVE,      /* a finished job's bytes are not given back */
    STAGEPOOL_MUT_NOEXPIRE,    /* a pool found full refuses for ever */
    STAGEPOOL_MUT_NOCLEAR,     /* a pool found full refuses at once even after a file got in */
    STAGEPOOL_MUT_ACTIVEUNLOCKED, /* inflight looks at the running jobs without the mutex: one can be freed under it */
};
void stagepool_set_mutant(int m);

#endif
