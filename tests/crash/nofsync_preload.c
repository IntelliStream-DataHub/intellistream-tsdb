/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * nofsync_preload: tiny LD_PRELOAD mutant used ONLY by crash-suite self-tests to prove
 * that dm-log-writes and VM power-cut harnesses detect missing fsync/fdatasync durability.
 */
#define _GNU_SOURCE
#include <unistd.h>

int fsync(int fd) {
    (void)fd;
    return 0;
}

int fdatasync(int fd) {
    (void)fd;
    return 0;
}

int syncfs(int fd) {
    (void)fd;
    return 0;
}
