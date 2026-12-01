/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Read-only startup version checks for per-server state files (docs/design-cluster-data.md E39, E40, §14.2).
 *
 * Every check opens files read-only without modifying or creating anything so a version mismatch refuses startup
 * (exit 1) before any engine or peer link opens, leaving state and data directories byte-identical.
 */
#ifndef TSDBD_STATEVER_H
#define TSDBD_STATEVER_H

#include <stddef.h>
#include <stdint.h>

#define STATEVER_WINDOW_MSG "this release needs a maintenance window: see its CHANGELOG (docs/release.md)"

/* server/cluster.c: validates <state_dir>/NODE, snapshot, copy, snapshot.install, raft/log-*, raft/hard.
 * Returns 0 if no version mismatch is found (missing files are ok), or -1 with one clear line in err. */
int cluster_check_state_versions(const char *state_dir, char *err, size_t errlen);

/* src/disk.c: returns 1 if <path>/DISK has valid magic+checksum of a version != DISK_META_VERSION (filling
 * *got_ver and *want_ver), 0 otherwise (missing, current version, or corrupt). */
int disk_check_version(const char *path, uint32_t *got_ver, uint32_t *want_ver);

/* src/replfile.c: returns 1 if <path> (REPL) has any slot with valid "DS_BREP<d>" magic+checksum of version != 2
 * (filling *got_ver and *want_ver), 0 otherwise. */
int replfile_check_version(const char *path, unsigned *got_ver, unsigned *want_ver);

/* src/fno.c: returns 1 if <path> (FNO) has any slot with valid "TSDBFNO<d>" magic+checksum of version != 1
 * (filling *got_ver and *want_ver), 0 otherwise. */
int fno_check_version(const char *path, unsigned *got_ver, unsigned *want_ver);

/* src/chunkstore.c: read-only check of <store_path>/META and <store_path>/s<vol>/EPOCH (no flock, no writes).
 * Returns 0 if ok or missing, -1 with one clear line in err on version mismatch. */
int chunk_store_check_versions(const char *store_path, char *err, size_t errlen);

#endif /* TSDBD_STATEVER_H */
