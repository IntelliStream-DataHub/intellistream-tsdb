/* SPDX-License-Identifier: AGPL-3.0-only */
#ifndef TSDB_ONDISK_H
#define TSDB_ONDISK_H
/*
 * ondisk.h: a start relies only on what is on the disk (ondisk.c says why).
 */
#include <stdbool.h>

/* Before an open reads the file `name` (open as fd) and relies on it: what an earlier process wrote and never synced is written
 * now, and what a failed sync left in the page cache is thrown away, so the next read gives what the disk holds. A file that was
 * cut short by it keeps its size and reads as zeros there. 0, or TSDB_ERR_IO with a line naming the file: the caller fails its open. */
int ondisk_file(int fd, const char *name);
/* The same for a file that is about to be opened by its name in dirfd. A file that is not there is 0: its reader says so. */
int ondisk_name(int dirfd, const char *name);
/* Before the names in a directory are relied on: a name made, renamed or removed by a process that died before its fsync is
 * made durable. `what` names the directory in the line on failure. 0 or TSDB_ERR_IO. */
int ondisk_dir(int dirfd, const char *what);
/* The same for the directory that holds the directory `path`: is its name there after a power loss? One that this user may not
 * open, or whose file system cannot sync a directory, is somebody else's (a mount point's parent): 0. */
int ondisk_parent(const char *path);
/* Test hook: whether TSDB_ONDISK_MUTANT plants the bug m (never without TSDB_TEST_HOOKS). */
bool ondisk_mutant(const char *m);

#endif
