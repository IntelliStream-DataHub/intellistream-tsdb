/* SPDX-License-Identifier: AGPL-3.0-only */
/*-------------------------------------------------------------------------
 *
 * cs_wcache.c
 *	  Whether a block device's write cache can hold what a sync acknowledged.
 *
 * INTERFACE ROUTINES
 *		cs_wcache_check		- probe and judge an open device, log what was found
 *		cs_wcache_probe		- ask the kernel, and when it matters the drive
 *		cs_wcache_judge		- accept, accept with a WARN, or refuse two answers
 *		cs_wcache_parse_mode_sense10 - the WCE bit of a MODE SENSE(10) answer
 *		cs_wcache_parse_nvme_vwc - the VWC bit of an Identify Controller answer
 *
 * NOTES
 *	  Every acknowledgement this store gives rests on the FLUSH the block
 *	  layer sends at a sync: `cs_sync` ends in fdatasync, which on a block
 *	  device is a cache flush. The kernel sends it only while the disk's
 *	  `queue/write_cache` says "write back". A drive that keeps a volatile
 *	  cache under a kernel told "write through" -- by an operator, a udev
 *	  rule, a tuning guide that turns off flushes for speed -- is never
 *	  flushed, and every write it acknowledged sits in that cache until the
 *	  drive gets round to it. One drive model across a power domain makes
 *	  that loss correlated past `m` (plan 28h, 4097, item 1, P1-25).
 *
 *	  So a read-write open of a block device asks two questions. The kernel
 *	  first: `/sys/dev/block/MAJ:MIN` from the open descriptor's st_rdev, so
 *	  a /dev/mapper or /dev/disk/by-id name finds the device it really is;
 *	  a partition's directory sits inside its disk's, and the disk's queue
 *	  is the one that counts. When the kernel says "write back" that is the
 *	  answer: a FLUSH goes with every sync, and a drive that ignores one is
 *	  what the per-model acceptance power cut finds, not something an open
 *	  can.
 *
 *	  A stacked device (dm: LVM, dm-crypt, /dev/mapper; md) has a queue of
 *	  its own, and its word is not its drives': a dm map says "write back"
 *	  over a loop or a disk whose queue was set to write through before or
 *	  after the map was made (measured, kernel 6.19), and md advertises a
 *	  cache whatever its members say. A FLUSH sent to it is forwarded to
 *	  each member, whose own queue then drops it if it says write through.
 *	  So the walk follows `slaves/` from the opened device down to the
 *	  drives under it (each slave that is a partition stands for its disk),
 *	  and judges each drive by every queue on its path: write back only when
 *	  every one of them says so, write through when any does (a FLUSH stops
 *	  there), unknown when any could not be read. The verdict is the worst
 *	  drive's, and the message names that drive and the queue to fix. A
 *	  drive under a stack is asked through its own node, `/dev/<disk>`
 *	  opened read-only, since dm and md pass neither question down. A stack
 *	  deeper than WC_STACK_DEPTH or with more than WC_STACK_LEAVES drives is
 *	  not walked to its end, and is unknown.
 *
 *	  Otherwise the drive is asked, read-only: SCSI (and SATA through
 *	  the kernel's translation) a MODE SENSE(10) of the caching page's
 *	  current values, the WCE bit; NVMe the Identify Controller's VWC bit,
 *	  and when a cache is present, Get Features 0x06. Nothing is ever set on
 *	  a drive. A loop device, most dm and md devices and virtio answer
 *	  neither, and are unknown.
 *
 *	  The verdict (cs_wcache_judge): write back is accepted whatever the
 *	  drive; write through over a drive with no volatile cache, or one that
 *	  is off, is accepted; write through over a cache that is on is refused,
 *	  naming both fixes; anything not known is accepted with a WARN naming
 *	  the question that could not be asked and the same fixes. Refused, not
 *	  an ERR on a health page, because the page is read after the power cut
 *	  and the writes it would be about were acknowledged before it. The
 *	  refusal is an open that failed, so the node runs its other devices and
 *	  this one is DOWN (and OUT on the timer) as any unopenable device is,
 *	  and the reopen loop takes it in once it is mended (#322). No setting
 *	  turns it off: each fix is one command, and a drive with power-loss
 *	  protection says it has no volatile cache.
 *
 *	  Every answer read from a drive is bytes from hardware: the parsers
 *	  bound every offset by what the drive said it returned and by the
 *	  buffer, and an answer that does not parse is "unknown", never "off".
 *
 *	  XXX: a drive that turns its cache back on after a reset (some SATA
 *	  drives do) is not seen until the next open; plan 28h names it. So is
 *	  a member added to a stack (an LVM extension) after the open.
 *
 *	  ISO_TEST_WCACHE_DRIVE_CACHES (debug builds only, said at WARN): every
 *	  drive asked answers that its cache is on, so a tier-2 scenario can
 *	  drive the refusal and the reopen through a real kernel's queues.
 *
 *-------------------------------------------------------------------------
 */
#include "chunkstore/cs_wcache.h"

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <linux/nvme_ioctl.h>
#include <scsi/sg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/ioctl.h>
#include <sys/sysmacros.h>
#include <unistd.h>

#include "common/log.h"
#include "common/util.h"

/* How long a drive may take over one question before it is unknown. */
#define WC_DRIVE_TIMEOUT_MS 5000

/* MODE SENSE(10) and the caching mode page (SPC-4 6.15, SBC-3 6.5.5). */
#define SCSI_MODE_SENSE10 0x5a
#define SCSI_CACHING_PAGE 0x08
#define SCSI_WCE 0x04

/* NVMe admin commands and the volatile write cache feature (NVMe base 5.15.2, 5.27.1.4). */
#define NVME_ADMIN_IDENTIFY 0x06
#define NVME_ADMIN_GET_FEATURES 0x0a
#define NVME_CNS_CONTROLLER 0x01
#define NVME_FEAT_VWC 0x06
#define NVME_ID_CTRL_BYTES 4096
#define NVME_ID_CTRL_VWC 525

/* How deep a stack of devices (dm over md over a partition) is walked, and how many drives under
 * one open are asked at most. Past either the answer is unknown: a WARN, never an accept. */
#define WC_STACK_DEPTH 8
#define WC_STACK_LEAVES 16

static int real_ioctl(int fd, unsigned long request, void *arg)
{
	return ioctl(fd, request, arg);
}

/*
 * cs_wcache_judge
 *		The verdict on what the kernel and the drive said (plan 28h's table).
 *
 * Pure. Write back is accepted whatever the drive says; write through is accepted over a drive
 * with nothing volatile, refused over a cache that is on, and accepted with a WARN when the drive
 * could not say; a kernel that could not be read is accepted with a WARN.
 */
cs_wc_verdict cs_wcache_judge(cs_wc_kernel kernel, cs_wc_drive drive)
{
	if (kernel == CS_WC_KERNEL_WRITE_BACK)
		return CS_WC_ACCEPT;
	if (kernel != CS_WC_KERNEL_WRITE_THROUGH)
		return CS_WC_WARN;
	if (drive == CS_WC_DRIVE_ON)
		return CS_WC_REFUSE;
	return drive == CS_WC_DRIVE_OFF ? CS_WC_ACCEPT : CS_WC_WARN;
}

/*
 * cs_wcache_parse_mode_sense10
 *		The WCE bit of the caching page in a MODE SENSE(10) answer of `len` bytes.
 *
 * The header's mode data length and block descriptor length come from the drive and are
 * trusted only as far as `len`: the page must lie wholly inside both the bytes received and
 * the length the drive claimed. Anything else -- too short, another page, a page too short to
 * hold byte 2 -- is CS_WC_DRIVE_UNKNOWN.
 */
cs_wc_drive cs_wcache_parse_mode_sense10(const uint8_t *buf, size_t len)
{
	if (!buf || len < 8)
		return CS_WC_DRIVE_UNKNOWN;
	/* The mode data length counts the bytes after itself. */
	size_t claimed = ((size_t)buf[0] << 8 | buf[1]) + 2;
	if (claimed < len)
		len = claimed;
	size_t page = 8 + ((size_t)buf[6] << 8 | buf[7]);
	if (page + 3 > len)
		return CS_WC_DRIVE_UNKNOWN;
	if ((buf[page] & 0x3f) != SCSI_CACHING_PAGE || buf[page + 1] < 1)
		return CS_WC_DRIVE_UNKNOWN;
	return (buf[page + 2] & SCSI_WCE) ? CS_WC_DRIVE_ON : CS_WC_DRIVE_OFF;
}

/*
 * cs_wcache_parse_nvme_vwc
 *		Whether an Identify Controller answer says the controller has a volatile write cache.
 *
 * CS_WC_DRIVE_ON means one is present (whether it is enabled is Get Features' question),
 * CS_WC_DRIVE_OFF that none is, CS_WC_DRIVE_UNKNOWN that `len` does not reach the byte.
 */
cs_wc_drive cs_wcache_parse_nvme_vwc(const uint8_t *id_ctrl, size_t len)
{
	if (!id_ctrl || len <= NVME_ID_CTRL_VWC)
		return CS_WC_DRIVE_UNKNOWN;
	return (id_ctrl[NVME_ID_CTRL_VWC] & 0x01) ? CS_WC_DRIVE_ON : CS_WC_DRIVE_OFF;
}

/* One queue's answer. `real` is a resolved sysfs directory of a block device; a partition's is cut
 * back, in place, to its disk's, since a partition has no queue of its own. Fills disk, nvme,
 * sysfs, kernel and kernel_why of `out`. */
static void read_queue(char *real, const char *root, cs_wc_found *out)
{
	/* A partition is a directory inside its disk's, marked by a `partition` file. */
	char probe[PATH_MAX + 32];
	snprintf(probe, sizeof probe, "%s/partition", real);
	if (access(probe, F_OK) == 0) {
		char *slash = strrchr(real, '/');
		if (slash && slash != real)
			*slash = '\0';
	}
	const char *base = strrchr(real, '/');
	iso_strlcpy(out->disk, base ? base + 1 : real, sizeof out->disk);
	out->nvme = strncmp(out->disk, "nvme", 4) == 0;
	snprintf(out->sysfs, sizeof out->sysfs, "%s/block/%s/queue/write_cache", root, out->disk);

	snprintf(probe, sizeof probe, "%s/queue/write_cache", real);
	FILE *f = fopen(probe, "re");
	if (!f) {
		snprintf(out->kernel_why, sizeof out->kernel_why, "%s", strerror(errno));
		return;
	}
	char word[32] = "";
	bool ok = fgets(word, sizeof word, f) != NULL;
	fclose(f);
	word[strcspn(word, "\n")] = '\0';
	if (ok && strcmp(word, "write back") == 0)
		out->kernel = CS_WC_KERNEL_WRITE_BACK;
	else if (ok && strcmp(word, "write through") == 0)
		out->kernel = CS_WC_KERNEL_WRITE_THROUGH;
	else
		snprintf(out->kernel_why, sizeof out->kernel_why, "it says \"%s\"", word);
}

/* The opened device's own queue, found from its device number; `real` (PATH_MAX) gets its sysfs
 * directory, or "" when there is none. */
static void probe_kernel(dev_t rdev, const char *root, char *real, cs_wc_found *out)
{
	char link[256];
	snprintf(link, sizeof link, "%s/dev/block/%u:%u", root, major(rdev), minor(rdev));
	iso_strlcpy(out->sysfs, link, sizeof out->sysfs);
	if (!realpath(link, real)) {
		real[0] = '\0';
		snprintf(out->kernel_why, sizeof out->kernel_why, "%s", strerror(errno));
		return;
	}
	read_queue(real, root, out);
}

/* SCSI, and SATA behind the kernel's translation: MODE SENSE(10) of the caching page's current
 * values, with no block descriptors asked for. */
static cs_wc_drive ask_scsi(int fd, int (*io)(int, unsigned long, void *), char *how,
			    size_t howsize)
{
	uint8_t buf[252], sense[32];
	uint8_t cdb[10] = { SCSI_MODE_SENSE10, 0x08 /* DBD */, SCSI_CACHING_PAGE, 0, 0, 0, 0, 0,
			    sizeof buf, 0 };
	memset(buf, 0, sizeof buf);
	sg_io_hdr_t h;
	memset(&h, 0, sizeof h);
	h.interface_id = 'S';
	h.dxfer_direction = SG_DXFER_FROM_DEV;
	h.cmd_len = sizeof cdb;
	h.cmdp = cdb;
	h.mx_sb_len = sizeof sense;
	h.sbp = sense;
	h.dxfer_len = sizeof buf;
	h.dxferp = buf;
	h.timeout = WC_DRIVE_TIMEOUT_MS;
	if (io(fd, SG_IO, &h) != 0) {
		snprintf(how, howsize, "SCSI MODE SENSE could not be sent: %s", strerror(errno));
		return CS_WC_DRIVE_UNKNOWN;
	}
	if ((h.info & SG_INFO_OK_MASK) != SG_INFO_OK || h.status || h.host_status ||
	    h.driver_status) {
		snprintf(how, howsize,
			 "SCSI MODE SENSE of the caching page was refused (status %u, host %u, "
			 "driver %u)",
			 (unsigned)h.status, (unsigned)h.host_status, (unsigned)h.driver_status);
		return CS_WC_DRIVE_UNKNOWN;
	}
	if (h.resid < 0 || (size_t)h.resid > sizeof buf) {
		snprintf(how, howsize, "SCSI MODE SENSE answered an impossible length (resid %d)",
			 h.resid);
		return CS_WC_DRIVE_UNKNOWN;
	}
	cs_wc_drive d = cs_wcache_parse_mode_sense10(buf, sizeof buf - (size_t)h.resid);
	snprintf(how, howsize, "SCSI caching page: %s",
		 d == CS_WC_DRIVE_ON    ? "WCE 1, a volatile cache that is on"
		 : d == CS_WC_DRIVE_OFF ? "WCE 0, the cache is off"
					: "an answer that did not parse");
	return d;
}

/* NVMe: Identify Controller's VWC, then Get Features 0x06 when there is a cache to ask about. */
static cs_wc_drive ask_nvme(int fd, int (*io)(int, unsigned long, void *), char *how,
			    size_t howsize)
{
	uint8_t *id = calloc(1, NVME_ID_CTRL_BYTES);
	if (!id) {
		snprintf(how, howsize, "NVMe Identify Controller: out of memory");
		return CS_WC_DRIVE_UNKNOWN;
	}
	struct nvme_admin_cmd c;
	memset(&c, 0, sizeof c);
	c.opcode = NVME_ADMIN_IDENTIFY;
	c.addr = (uint64_t)(uintptr_t)id;
	c.data_len = NVME_ID_CTRL_BYTES;
	c.cdw10 = NVME_CNS_CONTROLLER;
	c.timeout_ms = WC_DRIVE_TIMEOUT_MS;
	int rc = io(fd, NVME_IOCTL_ADMIN_CMD, &c);
	cs_wc_drive vwc = rc == 0 ? cs_wcache_parse_nvme_vwc(id, NVME_ID_CTRL_BYTES)
				  : CS_WC_DRIVE_UNKNOWN;
	free(id);
	if (rc != 0) {
		/* A negative answer is the ioctl's; a positive one is the controller's status. */
		if (rc < 0)
			snprintf(how, howsize, "NVMe Identify Controller could not be sent: %s",
				 strerror(errno));
		else
			snprintf(how, howsize, "NVMe Identify Controller was refused (status %#x)",
				 (unsigned)rc);
		return CS_WC_DRIVE_UNKNOWN;
	}
	if (vwc == CS_WC_DRIVE_OFF) {
		snprintf(how, howsize, "NVMe VWC 0, no volatile write cache");
		return CS_WC_DRIVE_OFF;
	}

	memset(&c, 0, sizeof c);
	c.opcode = NVME_ADMIN_GET_FEATURES;
	c.cdw10 = NVME_FEAT_VWC; /* SEL 0: the current value */
	c.timeout_ms = WC_DRIVE_TIMEOUT_MS;
	rc = io(fd, NVME_IOCTL_ADMIN_CMD, &c);
	if (rc != 0) {
		snprintf(how, howsize,
			 "NVMe VWC 1, a volatile write cache, and Get Features 0x06 could not say "
			 "whether it is on (%s %#x)",
			 rc < 0 ? strerror(errno) : "status", rc < 0 ? 0u : (unsigned)rc);
		return CS_WC_DRIVE_UNKNOWN;
	}
	bool on = (c.result & 0x01) != 0;
	snprintf(how, howsize, "NVMe VWC 1, a volatile write cache that is %s", on ? "on" : "off");
	return on ? CS_WC_DRIVE_ON : CS_WC_DRIVE_OFF;
}

/* What the queues on one drive's path say together: write through when any does (the FLUSH stops
 * there; `queue` is the first such), else unknown when any could not be read (`queue` and `why`
 * say which), else write back. */
typedef struct {
	cs_wc_kernel kernel;
	char queue[192];
	char why[96];
} wc_path;

/* One walk from an opened device down to its drives. */
typedef struct {
	const char *root, *dev_root;
	int (*io)(int, unsigned long, void *);
	int top_fd;	   /* the open descriptor, which asks the drive when there is no stack */
	unsigned leaves;   /* drives judged */
	bool stacked;	   /* the opened device has slaves */
	bool over;	   /* a bound cut the walk short */
	bool have;	   /* `worst` holds a drive */
	cs_wc_found worst; /* the drive with the worst verdict, as judged */
	char names[128];   /* the drives judged, comma separated, cut short when long */
} wc_walk;

static void wc_path_add(wc_path *p, const cs_wc_found *q)
{
	if (p->kernel == CS_WC_KERNEL_WRITE_THROUGH)
		return;
	if (q->kernel == CS_WC_KERNEL_WRITE_THROUGH) {
		p->kernel = CS_WC_KERNEL_WRITE_THROUGH;
		iso_strlcpy(p->queue, q->sysfs, sizeof p->queue);
	} else if (q->kernel == CS_WC_KERNEL_UNREADABLE && p->kernel == CS_WC_KERNEL_WRITE_BACK) {
		p->kernel = CS_WC_KERNEL_UNREADABLE;
		iso_strlcpy(p->queue, q->sysfs, sizeof p->queue);
		iso_strlcpy(p->why, q->kernel_why, sizeof p->why);
	}
}

/* Judge one drive by its path: ask it when the path does not say write back, and keep it when its
 * verdict is the worst yet. `top` says the drive is the opened device itself, asked through the
 * open descriptor; a drive under a stack is opened read-only by its own name. */
static void wc_judge_drive(wc_walk *w, const cs_wc_found *q, const wc_path *p, bool top)
{
	cs_wc_found f = *q;
	f.kernel = p->kernel;
	if (p->kernel != CS_WC_KERNEL_WRITE_BACK) {
		iso_strlcpy(f.sysfs, p->queue, sizeof f.sysfs);
		iso_strlcpy(f.kernel_why, p->why, sizeof f.kernel_why);
	}
	if (w->names[0] && strlen(w->names) + 2 < sizeof w->names)
		strcat(w->names, ", ");
	if (strlen(w->names) + strlen(f.disk) < sizeof w->names)
		strcat(w->names, f.disk);
	w->leaves++;

	if (f.kernel == CS_WC_KERNEL_WRITE_BACK) {
		snprintf(f.how, sizeof f.how, "not asked: the kernel flushes it");
	} else {
		int fd = w->top_fd;
		if (!top) {
			char dev[160];
			int n = snprintf(dev, sizeof dev, "%s/%s", w->dev_root, f.disk);
			fd = n > 0 && (size_t)n < sizeof dev
				     ? open(dev, O_RDONLY | O_CLOEXEC | O_NONBLOCK)
				     : -1;
			if (fd < 0)
				snprintf(f.how, sizeof f.how, "%.48s could not be opened to ask it: %.40s",
					 f.disk, strerror(errno));
		}
		/* The opened device is asked through the caller's descriptor as it stands: the
		 * caller opened it, and a test passes -1 with its own ioctl. */
		bool can = top || fd >= 0;
		if (can && f.nvme) {
			f.drive = ask_nvme(fd, w->io, f.how, sizeof f.how);
		} else if (can) {
			f.drive = ask_scsi(fd, w->io, f.how, sizeof f.how);
			if (f.drive == CS_WC_DRIVE_UNKNOWN && !f.disk[0]) {
				char scsi[sizeof f.how];
				iso_strlcpy(scsi, f.how, sizeof scsi);
				f.drive = ask_nvme(fd, w->io, f.how, sizeof f.how);
				if (f.drive == CS_WC_DRIVE_UNKNOWN)
					iso_strlcpy(f.how, scsi, sizeof f.how);
			}
		}
		if (!top && fd >= 0)
			close(fd);
	}
	cs_wc_verdict v = cs_wcache_judge(f.kernel, f.drive);
	if (!w->have || v > cs_wcache_judge(w->worst.kernel, w->worst.drive)) {
		w->worst = f;
		w->have = true;
	}
}

/* From the device whose resolved sysfs directory is `real` (judged as `q`) down to every drive
 * under it, `p` being what the queues above it said. A device with no slaves is a drive. Bytes
 * read here are directory names under sysfs: each is bounded by the buffers, and a name that does
 * not fit is a device that could not be read. */
static void wc_walk_down(wc_walk *w, const char *real, const cs_wc_found *q, wc_path p,
			 unsigned depth)
{
	wc_path_add(&p, q);
	char dir[512];
	int n = real[0] ? snprintf(dir, sizeof dir, "%s/slaves", real) : -1;
	DIR *d = n > 0 && (size_t)n < sizeof dir ? opendir(dir) : NULL;
	bool any = false;
	if (d) {
		struct dirent *e;
		while ((e = readdir(d)) != NULL) {
			if (e->d_name[0] == '.')
				continue;
			any = true;
			if (depth == 0)
				w->stacked = true;
			if (depth + 1 >= WC_STACK_DEPTH || w->leaves >= WC_STACK_LEAVES) {
				w->over = true;
				break;
			}
			char link[768];
			cs_wc_found m;
			memset(&m, 0, sizeof m);
			n = snprintf(link, sizeof link, "%s/%s", dir, e->d_name);
			char *sub = n > 0 && (size_t)n < sizeof link ? realpath(link, NULL) : NULL;
			if (!sub) {
				iso_strlcpy(m.disk, e->d_name, sizeof m.disk);
				snprintf(m.sysfs, sizeof m.sysfs, "%.180s", link);
				snprintf(m.kernel_why, sizeof m.kernel_why, "%s",
					 n > 0 && (size_t)n < sizeof link ? strerror(errno)
									  : "name too long");
				wc_path mp = p;
				wc_path_add(&mp, &m);
				wc_judge_drive(w, &m, &mp, false);
				continue;
			}
			read_queue(sub, w->root, &m);
			wc_walk_down(w, sub, &m, p, depth + 1);
			free(sub);
		}
		closedir(d);
	}
	if (!any)
		wc_judge_drive(w, q, &p, depth == 0);
}

/*
 * cs_wcache_probe
 *		What the kernel, and when it matters the drive, say of `fd`'s write cache.
 *
 * `fd` is an open block device and `rdev` its st_rdev. A stacked device is walked down to its
 * drives, and `out` is the drive with the worst verdict, its `kernel` what every queue on its path
 * says together and its `sysfs` the queue that decided (the NOTES above); `out->top` and
 * `out->members` say what was opened and how many drives are under it (0: it is the drive). A
 * drive is asked only when its path did not say "write back" -- then a FLUSH goes with every sync
 * whatever the drive keeps. A device whose disk sysfs did not name is asked as SCSI first, then as
 * NVMe. Read-only: no command sent sets anything on a drive. Never fails; what it could not learn
 * is unknown, and `out->how` / `out->kernel_why` say why.
 */
void cs_wcache_probe(int fd, dev_t rdev, const cs_wcache_env *env, cs_wc_found *out)
{
	wc_walk w;
	memset(&w, 0, sizeof w);
	w.root = env && env->sysfs_root ? env->sysfs_root : "/sys";
	w.dev_root = env && env->dev_root ? env->dev_root : "/dev";
	w.io = env && env->ioctl_fn ? env->ioctl_fn : real_ioctl;
	w.top_fd = fd;

	cs_wc_found top;
	memset(&top, 0, sizeof top);
	char real[PATH_MAX];
	probe_kernel(rdev, w.root, real, &top);
	wc_path p = { .kernel = CS_WC_KERNEL_WRITE_BACK };
	wc_walk_down(&w, real, &top, p, 0);

	*out = w.worst;
	iso_strlcpy(out->top, top.disk, sizeof out->top);
	iso_strlcpy(out->top_sysfs, top.sysfs, sizeof out->top_sysfs);
	out->members = w.stacked ? w.leaves : 0;
	iso_strlcpy(out->member_names, w.names, sizeof out->member_names);
	if (w.over && cs_wcache_judge(out->kernel, out->drive) != CS_WC_REFUSE) {
		/* What was not walked could be the drive that loses writes. */
		out->kernel = CS_WC_KERNEL_UNREADABLE;
		iso_strlcpy(out->sysfs, top.sysfs, sizeof out->sysfs);
		snprintf(out->kernel_why, sizeof out->kernel_why,
			 "the stack under it is deeper than %d or has more than %d drives",
			 WC_STACK_DEPTH, WC_STACK_LEAVES);
	}
}

#ifdef ISO_DEBUG
/* ISO_TEST_WCACHE_DRIVE_CACHES: a drive that, asked either question, says its cache is on. Only
 * the drive is faked; the kernel's queues and the walk over them are the real ones. */
static int caching_drive_ioctl(int fd, unsigned long req, void *arg)
{
	(void)fd;
	if (req == SG_IO) {
		sg_io_hdr_t *h = arg;
		uint8_t page[28] = { 0, 26, 0, 0, 0, 0, 0, 0, SCSI_CACHING_PAGE, 0x12, SCSI_WCE };
		size_t n = sizeof page < h->dxfer_len ? sizeof page : h->dxfer_len;
		memcpy(h->dxferp, page, n);
		h->resid = (int)(h->dxfer_len - n);
		h->status = h->host_status = h->driver_status = 0;
		h->info = SG_INFO_OK;
		return 0;
	}
	if (req == NVME_IOCTL_ADMIN_CMD) {
		struct nvme_admin_cmd *c = arg;
		if (c->opcode == NVME_ADMIN_IDENTIFY && c->data_len > NVME_ID_CTRL_VWC)
			((uint8_t *)(uintptr_t)c->addr)[NVME_ID_CTRL_VWC] = 0x01;
		c->result = 0x01;
		return 0;
	}
	errno = ENOTTY;
	return -1;
}
#endif

/*
 * cs_wcache_check
 *		Probe and judge an open block device, and say what was found.
 *
 * `path` is the name the device was opened by, for the message. The message -- the INFO or
 * WARN line logged here, or the refusal, which is not logged here since the caller's failed
 * open says it -- goes to `msg` when given. CS_WC_REFUSE means the caller must not use the
 * device: it keeps a volatile cache the kernel will never flush. Every message that is not
 * plain good news names both fixes.
 */
cs_wc_verdict cs_wcache_check(int fd, dev_t rdev, const char *path, const cs_wcache_env *env,
			      char *msg, size_t msgsize)
{
	char own[1024];
	if (!msg || !msgsize) {
		msg = own;
		msgsize = sizeof own;
	}
#ifdef ISO_DEBUG
	cs_wcache_env seam;
	if (getenv(CS_WCACHE_DRIVE_CACHES_ENV) && !(env && env->ioctl_fn)) {
		LOG_WARN("%s is set: every drive asked whether it keeps a write cache says it does "
			 "(a test seam)",
			 CS_WCACHE_DRIVE_CACHES_ENV);
		seam = env ? *env : (cs_wcache_env){ 0 };
		seam.ioctl_fn = caching_drive_ioctl;
		env = &seam;
	}
#endif
	cs_wc_found f;
	cs_wcache_probe(fd, rdev, env, &f);
	cs_wc_verdict v = cs_wcache_judge(f.kernel, f.drive);
	/* Under a stack the drive is one of its members: say which, and the queue that decided. */
	char who[160], drive_who[160];
	if (f.members) {
		snprintf(who, sizeof who, "the write cache of /dev/%s under it", f.disk);
		snprintf(drive_who, sizeof drive_who, "the drive /dev/%s under it", f.disk);
	} else {
		iso_strlcpy(who, "its write cache", sizeof who);
		iso_strlcpy(drive_who, "this drive", sizeof drive_who);
	}

	char dev[96];
	if (f.disk[0])
		snprintf(dev, sizeof dev, "/dev/%s", f.disk);
	else
		iso_strlcpy(dev, path, sizeof dev);
	char fix_drive[160];
	if (f.nvme)
		snprintf(fix_drive, sizeof fix_drive, "nvme set-feature %s -f 6 -v 0", dev);
	else if (f.disk[0])
		snprintf(fix_drive, sizeof fix_drive, "sdparm --clear=WCE %s", dev);
	else
		snprintf(fix_drive, sizeof fix_drive,
			 "sdparm --clear=WCE, or nvme set-feature -f 6 -v 0, on %s", dev);

	if (v == CS_WC_REFUSE) {
		/* The fixes first: a caller's buffer may be shorter than the whole story. */
		snprintf(msg, msgsize,
			 "%s: refused, %s is on and never flushed: echo \"write back\" > %s (and "
			 "remove the rule that set write through), or turn the drive's cache off (%s). "
			 "The kernel says write through and the drive %s, so a write it acknowledged "
			 "could be lost at a power cut",
			 path, who, f.sysfs, fix_drive, f.how);
		return v;
	}
	if (v == CS_WC_ACCEPT) {
		if (f.kernel == CS_WC_KERNEL_WRITE_BACK && f.members)
			snprintf(msg, msgsize,
				 "%s: write cache: %s says write back, and so does every queue down "
				 "to its %u drive(s) (%s), so the kernel flushes them at every sync",
				 path, f.top_sysfs, f.members, f.member_names);
		else if (f.kernel == CS_WC_KERNEL_WRITE_BACK)
			snprintf(msg, msgsize,
				 "%s: write cache: %s says write back, so the kernel flushes the "
				 "drive at every sync",
				 path, f.sysfs);
		else
			snprintf(msg, msgsize,
				 "%s: write cache: nothing volatile (%s), so the kernel's write "
				 "through (%s) loses nothing",
				 path, f.how, f.sysfs);
		LOG_INFO("%s", msg);
		return v;
	}
	if (f.kernel == CS_WC_KERNEL_WRITE_THROUGH)
		snprintf(msg, msgsize,
			 "%s: write cache: the kernel will never flush %s (%s says write through), "
			 "and whether it keeps a volatile cache could not be asked (%s); if it does, "
			 "a write it acknowledged could be lost at a power cut. Either echo \"write "
			 "back\" > %s, or make sure the drive's cache is off (%s)",
			 path, drive_who, f.sysfs, f.how, f.sysfs, fix_drive);
	else
		snprintf(msg, msgsize,
			 "%s: write cache: %s could not be read (%s), so whether a sync reaches the "
			 "media is not known (the drive: %s). Make sure it says write back, or that "
			 "the drive's cache is off (%s)",
			 path, f.sysfs, f.kernel_why, f.how, fix_drive);
	LOG_WARN("%s", msg);
	return v;
}
