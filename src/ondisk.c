/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * ondisk.c: what a start may rely on.
 *
 * A process that dies does not take the page cache with it. The next one reads what the first wrote, whether or not it ever
 * reached the disk, and nothing in the bytes says which:
 *
 *   - killed between a write and its sync, the pages are dirty. They may reach the disk later, or never;
 *   - stopped because the sync FAILED, the pages are clean: the kernel gave up on them, reported the error once, to the
 *     process that is gone, and keeps them as if they were written. No later sync writes them or says a word.
 *
 * A start that reads such bytes acknowledges on them (a series id, a retention limit, the epoch of a fence, the next log
 * number), and the next power loss takes them away. With two slots that are written in turn it is worse: the next store
 * overwrites the slot that is really on the disk, because the one in the cache looks newer.
 *
 * So every file that a writer's or a replica's open reads and relies on goes through ondisk_file first: a sync, for the dirty
 * pages; then POSIX_FADV_DONTNEED, for the clean ones, which leaves dirty pages alone and hence comes second. What is read
 * after that is the disk's. Where the disk never got a page the file keeps its size (in memory) and reads as zeros: a torn tail or a
 * bad slot for every reader here, which is what it is. A sync that fails fails the open: the error may be about this very file.
 *
 * Not used where nothing would be gained: by an open that only reads (it acknowledges nothing, and a follower may not sync
 * another host's file), with fsync = 0 (that database gave the promise up), for a file that is always written anew and synced
 * before anything relies on it (a part, a META, a snapshot), and for the WAL of a plain writer, whose rows go into parts at the
 * open, before the segment may go. A WAL segment that stays (a replica's, the change feed's) has wal_tail_true
 * (memtable.c), which does not throw away records it can still save.
 */
#include "ondisk.h"

#include "internal.h"

#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

/* Test hook: TSDB_ONDISK_MUTANT=nosync | nodrop plants a helper that forgets one of its halves, skip:SITE a caller that
 * forgot the helper (tests/test_ondisk.c). */
bool ondisk_mutant(const char *m)
{
#ifdef TSDB_TEST_HOOKS
    const char *e = getenv("TSDB_ONDISK_MUTANT");
    return e && strcmp(e, m) == 0;
#else
    (void)m;
    return false;
#endif
}

static bool skipped(const char *site)
{
#ifdef TSDB_TEST_HOOKS
    const char *e = getenv("TSDB_ONDISK_MUTANT");
    return e && strncmp(e, "skip:", 5) == 0 && strcmp(e + 5, site) == 0;
#else
    (void)site;
    return false;
#endif
}

static int ondisk_fail(int fd, const char *site, const char *what, int err)
{
    char self[64], path[PATH_MAX];
    snprintf(self, sizeof self, "/proc/self/fd/%d", fd);
    ssize_t n = readlink(self, path, sizeof path - 1); /* most callers know only the name in its directory */
    path[n > 0 ? n : 0] = '\0';
    fprintf(stderr, "tsdb: %s: cannot %s: %s: what an earlier process wrote may not be on the disk, so it is not used\n",
            n > 0 ? path : site, what, strerror(err));
    return TSDB_ERR_IO;
}

int ondisk_file(int fd, const char *site)
{
    if (skipped(site))
        return 0;
    if (!ondisk_mutant("nosync") && tsdb_fdatasync(fd) != 0)
        return ondisk_fail(fd, site, "sync it", errno);
    int err = ondisk_mutant("nodrop") ? 0 : posix_fadvise(fd, 0, 0, POSIX_FADV_DONTNEED);
    return err ? ondisk_fail(fd, site, "read it from the disk", err) : 0;
}

int ondisk_name(int dirfd, const char *name, const char *site)
{
    int fd = openat(dirfd, name, O_RDONLY | O_CLOEXEC);
    if (fd < 0)
        return errno == ENOENT ? 0 : TSDB_ERR_IO;
    int rc = ondisk_file(fd, site);
    close(fd);
    return rc;
}

int ondisk_dir(int dirfd, const char *site)
{
    if (ondisk_mutant("nosync") || skipped(site) || tsdb_fsync(dirfd) == 0)
        return 0;
    return ondisk_fail(dirfd, site, "sync the directory", errno);
}

int ondisk_parent(const char *path, const char *site)
{
    char up[PATH_MAX];
    if (snprintf(up, sizeof up, "%s/..", path) >= (int)sizeof up)
        return TSDB_ERR_INVALID;
    int fd = open(up, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (fd < 0)
        return errno == EACCES || errno == EPERM ? 0 : TSDB_ERR_IO;
    int rc = 0;
    if (!ondisk_mutant("nosync") && !skipped(site) && tsdb_fsync(fd) != 0 && errno != EINVAL && errno != ENOSYS && errno != EROFS)
        rc = ondisk_fail(fd, site, "sync the directory above it", errno);
    close(fd);
    return rc;
}
