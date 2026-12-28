/* SPDX-License-Identifier: AGPL-3.0-only */
#ifndef TSDB_WAL_IO_SHM_H
#define TSDB_WAL_IO_SHM_H

#include <stdatomic.h>
#include <stdint.h>

#define TSDB_WAL_IO_SHM_MAGIC UINT64_C(0x5453444257414c31) /* "TSDBWAL1" */
#define TSDB_WAL_IO_SHM_CAP 32

/* Shared-memory ring buffer populated by tsdb (under TSDB_TEST_HOOKS when TSDB_TEST_WAL_IO_FILE is set)
 * so external harnesses (jepsen --nemesis kill --wal-sync-ms N) can observe WAL write/fdatasync intervals
 * across SIGKILL without LD_PRELOAD. Single writer (wal_writing role) updates spans before release-storing
 * count and clearing inflight_start_ns, so SIGKILL at any point leaves a torn-free snapshot for the parent
 * to read after waitpid(). */
struct tsdb_wal_io_span {
    _Atomic int64_t s;
    _Atomic int64_t e;
};

struct tsdb_wal_io_shm {
    _Atomic uint64_t magic;
    _Atomic int64_t pid;
    _Atomic int64_t inflight_start_ns; /* > 0 while wal_write_sync is inside write_full/fdatasync */
    _Atomic uint64_t count;            /* total completed non-empty WAL syncs recorded */
    struct tsdb_wal_io_span spans[TSDB_WAL_IO_SHM_CAP];
};

#endif
