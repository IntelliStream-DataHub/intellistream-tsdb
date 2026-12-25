/* SPDX-License-Identifier: AGPL-3.0-only */
#ifndef TSDB_ONDISK_H
#define TSDB_ONDISK_H
/*
 * ondisk.h: a start relies only on what is on the disk (ondisk.c says why).
 */
#include <stdbool.h>

/* `site` in all of these is the place that calls, FILE or FILE@WHERE when a file has several: the planted bug skip:SITE is one
 * caller that forgot the call, so that each is tested on its own. */

/* Before an open reads the file `fd` and relies on it: what an earlier process wrote and never synced is written now, and what a
 * failed sync left in the page cache is thrown away, so the next read gives what the disk holds. A file that was cut short by it
 * keeps its size and reads as zeros there. 0, or TSDB_ERR_IO with a line naming the file: the caller fails its open. */
int ondisk_file(int fd, const char *site);
/* The same for the file `name` in dirfd that is about to be opened. A file that is not there is 0: its reader says so. */
int ondisk_name(int dirfd, const char *name, const char *site);
/* Before the names in a directory are relied on: a name made, renamed or removed by a process that died before its fsync is
 * made durable. 0, or TSDB_ERR_IO with a line naming the directory.
 *
 * The limit: a sync is all there is for a directory. After one that FAILED the kernel may hold the names as clean, as it
 * does a file's pages, and no call drops them, so a later fsync can return 0 over names that are not on the disk. Whoever
 * saw the failure stopped (fail-stop); the start after it finds the names and cannot tell. ext4 and XFS keep names in a
 * journal, and one that cannot be written shuts the file system down: every later call fails until it is mounted again,
 * which reads the disk. */
int ondisk_dir(int dirfd, const char *site);
/* The same for the directory that holds the directory `path`: is its name there after a power loss? One that this user may not
 * open, or whose file system cannot sync a directory, is somebody else's (a mount point's parent): 0. */
int ondisk_parent(const char *path, const char *site);
/* Test hook: whether TSDB_ONDISK_MUTANT plants the bug m, "skip:SITE" included (never without TSDB_TEST_HOOKS). */
bool ondisk_mutant(const char *m);

#endif
