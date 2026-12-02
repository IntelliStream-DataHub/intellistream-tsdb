/* SPDX-License-Identifier: AGPL-3.0-only */
/*-------------------------------------------------------------------------
 *
 * cs_wcache.h
 *	  Whether a block device's write cache can hold what a sync acknowledged.
 *
 * The types a device open uses to ask the kernel and the drive about the
 * drive's volatile write cache, and the verdict on the answers (plan 28h,
 * 4097, item 1, P1-25). The design is in cs_wcache.c.
 *
 * Not a public header.
 *
 *-------------------------------------------------------------------------
 */
#ifndef ISO_CHUNKSTORE_CS_WCACHE_H
#define ISO_CHUNKSTORE_CS_WCACHE_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <sys/types.h>

/* What the kernel was told about the device: `queue/write_cache` of its disk. */
typedef enum {
	CS_WC_KERNEL_UNREADABLE = 0, /* no sysfs, no such file, or a word nobody expected */
	CS_WC_KERNEL_WRITE_BACK,     /* the block layer sends a FLUSH with every sync */
	CS_WC_KERNEL_WRITE_THROUGH,  /* it sends none: a cache the drive keeps is never flushed */
} cs_wc_kernel;

/* What the drive itself says of its volatile write cache. */
typedef enum {
	CS_WC_DRIVE_UNKNOWN = 0, /* not asked, no answer, or an answer that did not parse */
	CS_WC_DRIVE_OFF,	 /* no volatile cache, or one that is off: nothing to lose */
	CS_WC_DRIVE_ON,		 /* a volatile cache, on */
} cs_wc_drive;

typedef enum {
	CS_WC_ACCEPT = 0, /* every acknowledged write is on media at the sync */
	CS_WC_WARN,	  /* could not tell; opened, with a WARN naming the question */
	CS_WC_REFUSE,	  /* a cache that is on and that nobody flushes: not opened */
} cs_wc_verdict;

/* Where the questions go. A NULL environment, or a NULL field, is the real one: "/sys" and
 * ioctl(2). The unit tests hand a directory built to look like sysfs and an ioctl that answers
 * as a drive would, well or badly. */
typedef struct {
	const char *sysfs_root;
	int (*ioctl_fn)(int fd, unsigned long request, void *arg);
	const char *dev_root; /* where a drive under a stack is opened by name; NULL is "/dev" */
} cs_wcache_env;

/* Debug builds only: every drive asked answers that its write cache is on (cs_wcache.c). */
#define CS_WCACHE_DRIVE_CACHES_ENV "ISO_TEST_WCACHE_DRIVE_CACHES"

/* What one open found: the disk's name in sysfs ("sda", "nvme0n1", "dm-0"; empty when sysfs
 * could not say), the two answers, and the question the drive was asked or why none was. Under a
 * stack (dm, md) these describe the member drive with the worst verdict, `kernel` is what every
 * queue on its path says together and `sysfs` the queue that decided; `top` and `top_sysfs` are
 * the opened device's, and `members` counts the drives under it (0 when it is a drive). */
typedef struct {
	char disk[64];
	char sysfs[192];
	char top[64];
	char top_sysfs[192];
	unsigned members;
	char member_names[128];
	cs_wc_kernel kernel;
	cs_wc_drive drive;
	bool nvme;
	char how[128];
	char kernel_why[96]; /* why the kernel's answer is CS_WC_KERNEL_UNREADABLE */
} cs_wc_found;

cs_wc_verdict cs_wcache_judge(cs_wc_kernel kernel, cs_wc_drive drive);
void cs_wcache_probe(int fd, dev_t rdev, const cs_wcache_env *env, cs_wc_found *out);
cs_wc_verdict cs_wcache_check(int fd, dev_t rdev, const char *path, const cs_wcache_env *env,
			      char *msg, size_t msgsize);

cs_wc_drive cs_wcache_parse_mode_sense10(const uint8_t *buf, size_t len);
cs_wc_drive cs_wcache_parse_nvme_vwc(const uint8_t *id_ctrl, size_t len);

#endif /* ISO_CHUNKSTORE_CS_WCACHE_H */
