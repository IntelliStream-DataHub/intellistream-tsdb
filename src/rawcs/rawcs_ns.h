/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Namespace the iso_* helper symbols that also live in src/raft/compat.c so
 * rawcs objects in libtsdb.a link cleanly alongside raft_compat.o without
 * touching src/raft/ or duplicating logic.
 */
#ifndef TSDB_RAWCS_NS_H
#define TSDB_RAWCS_NS_H

#define iso_crc32c            rawcs_iso_crc32c
#define iso_errf              rawcs_iso_errf
#define iso_err_from_errno    rawcs_iso_err_from_errno
#define iso_fd_reopen         rawcs_iso_fd_reopen
#define iso_fd_reopen_remedy  rawcs_iso_fd_reopen_remedy
#define iso_fsync_parent      rawcs_iso_fsync_parent
#define iso_log_write         rawcs_iso_log_write
#define iso_now_ns            rawcs_iso_now_ns
#define iso_random_bytes      rawcs_iso_random_bytes
#define iso_rng_below         rawcs_iso_rng_below
#define iso_rng_double        rawcs_iso_rng_double
#define iso_rng_seed          rawcs_iso_rng_seed
#define iso_rng_shuffle       rawcs_iso_rng_shuffle
#define iso_rng_u64           rawcs_iso_rng_u64
#define iso_strerr            rawcs_iso_strerr
#define iso_strlcpy           rawcs_iso_strlcpy
#define iso_xcalloc           rawcs_iso_xcalloc
#define iso_xmalloc           rawcs_iso_xmalloc
#define iso_xmemdup           rawcs_iso_xmemdup
#define iso_xrealloc          rawcs_iso_xrealloc
#define iso_xstrdup           rawcs_iso_xstrdup

#endif /* TSDB_RAWCS_NS_H */
