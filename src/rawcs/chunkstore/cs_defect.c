/* SPDX-License-Identifier: AGPL-3.0-only */
/* The defect map (plan 28x): the list, its bound, and the drive it belongs to.
 *
 * A drive with a few weak sectors serves the rest of its platter for years, and the product works
 * round them -- a read that fails is served from parity, a region that keeps failing is retired.
 * What an operator needs is to *see* that it happened and what it cost, and, when the drive leaves
 * the cluster, a list of the places to skip if it is used as a plain disk. Both want the same thing:
 * the byte ranges the drive was seen to get wrong. That is all this list is. Where it came from is
 * the I/O that met the defect, rounded out to the sector; nothing here guesses at a neighbour.
 */
#include "chunkstore/cs_defect.h"

#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <linux/fs.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/ioctl.h>
#include <sys/stat.h>
#include <sys/sysmacros.h>
#include <unistd.h>

const char *cs_defect_reason_name(unsigned reason)
{
	switch (reason) {
	case CS_DEFECT_UNREADABLE:
		return "unreadable";
	case CS_DEFECT_WRITE_FAILED:
		return "write-failed";
	case CS_DEFECT_SLOW:
		return "slow";
	default:
		return "unknown";
	}
}

bool cs_defect_sector_ok(uint32_t sector)
{
	return sector >= 512 && sector <= 65536 && (sector & (sector - 1)) == 0;
}

void cs_defect_map_init(cs_defect_map *m, uint32_t sector, uint64_t dev_bytes)
{
	memset(m, 0, sizeof *m);
	m->sector = cs_defect_sector_ok(sector) ? sector : 512;
	m->dev_bytes = dev_bytes;
}

void cs_defect_map_free(cs_defect_map *m)
{
	free(m->e);
	m->e = NULL;
	m->alloc = 0;
	cs_defect_map_clear(m);
}

void cs_defect_map_clear(cs_defect_map *m)
{
	m->n = 0;
	m->coalesced = 0;
	memset(m->grew, 0, sizeof m->grew);
	m->grew_hour = 0;
}

bool cs_defect_round(uint64_t off, uint64_t len, uint32_t sector, uint64_t dev_bytes,
		     uint64_t *out_off, uint64_t *out_len)
{
	if (!len || off >= dev_bytes || !cs_defect_sector_ok(sector))
		return false;
	uint64_t end;
	if (__builtin_add_overflow(off, len, &end) || end > dev_bytes)
		end = dev_bytes;
	uint64_t s = sector;
	uint64_t lo = off - off % s;
	/* Up to the next sector boundary, unless that lies past the device: a device that is not a
	 * whole number of sectors ends at its last byte, and nothing can be read beyond it. */
	uint64_t hi = end % s ? end + (s - end % s) : end;
	if (hi < end || hi > dev_bytes)
		hi = dev_bytes;
	*out_off = lo;
	*out_len = hi - lo;
	return true;
}

/* The more severe of two reasons; 0 is "none". */
static uint8_t worse(uint8_t a, uint8_t b)
{
	if (!a)
		return b;
	if (!b)
		return a;
	return a < b ? a : b;
}

static uint32_t add_sat32(uint32_t a, uint32_t b)
{
	uint32_t r;
	return __builtin_add_overflow(a, b, &r) ? UINT32_MAX : r;
}

static uint32_t us_of(uint64_t ns)
{
	uint64_t us = ns / 1000u;
	return us > UINT32_MAX ? UINT32_MAX : (uint32_t)us;
}

/* `b` folded into `a`, which then covers both and everything between. */
static void fold(cs_defect_entry *a, const cs_defect_entry *b)
{
	uint64_t a_end = a->offset + a->length, b_end = b->offset + b->length;
	uint64_t lo = a->offset < b->offset ? a->offset : b->offset;
	uint64_t hi = a_end > b_end ? a_end : b_end;
	a->offset = lo;
	a->length = hi - lo;
	if (b->first_ns && (!a->first_ns || b->first_ns < a->first_ns))
		a->first_ns = b->first_ns;
	if (b->last_ns > a->last_ns)
		a->last_ns = b->last_ns;
	a->hits = add_sat32(a->hits, b->hits);
	if (b->worst_us > a->worst_us)
		a->worst_us = b->worst_us;
	a->reason = worse(a->reason, b->reason);
	a->seen |= b->seen;
	/* Healed only while every part of it is: a part seen bad since is bad. */
	a->flags = (uint8_t)((a->flags & b->flags & CS_DEFECT_F_HEALED) |
			     ((a->flags | b->flags) & ~CS_DEFECT_F_HEALED));
}

/* One more sighting that made a known place worse, in the bucket of the hour it came in. A clock
 * that stepped forward empties the hours it skipped; one that stepped back past the window counts
 * nothing rather than a stale hour. */
static void growth_note(cs_defect_map *m, uint64_t now_ns)
{
	uint64_t h = now_ns / CS_DEFECT_HOUR_NS;
	if (h > m->grew_hour) {
		uint64_t skip = h - m->grew_hour;
		for (uint64_t k = 1; k <= skip && k <= CS_DEFECT_GROWTH_HOURS; k++)
			m->grew[(m->grew_hour + k) % CS_DEFECT_GROWTH_HOURS] = 0;
		m->grew_hour = h;
	} else if (m->grew_hour - h >= CS_DEFECT_GROWTH_HOURS) {
		return;
	}
	uint32_t *b = &m->grew[h % CS_DEFECT_GROWTH_HOURS];
	*b = add_sat32(*b, 1);
}

static void reserve(cs_defect_map *m, uint32_t want)
{
	if (want <= m->alloc)
		return;
	uint32_t a = m->alloc ? m->alloc : 16;
	while (a < want)
		a *= 2;
	m->e = iso_xrealloc(m->e, (size_t)a * sizeof *m->e);
	m->alloc = a;
}

/* The two neighbours with the smallest gap between them, made one. */
static void coalesce_closest(cs_defect_map *m)
{
	if (m->n < 2)
		return;
	uint32_t best = 0;
	uint64_t best_gap = UINT64_MAX;
	for (uint32_t i = 0; i + 1 < m->n; i++) {
		uint64_t gap = m->e[i + 1].offset - (m->e[i].offset + m->e[i].length);
		if (gap < best_gap) {
			best_gap = gap;
			best = i;
		}
	}
	fold(&m->e[best], &m->e[best + 1]);
	memmove(&m->e[best + 1], &m->e[best + 2], (size_t)(m->n - best - 2) * sizeof *m->e);
	m->n--;
	m->coalesced++;
}

cs_defect_added cs_defect_add(cs_defect_map *m, uint64_t off, uint64_t len, cs_defect_reason why,
			      uint64_t now_ns, uint64_t took_ns)
{
	if (why < CS_DEFECT_UNREADABLE || why >= CS_DEFECT_REASON_MAX)
		return CS_DEFECT_IGNORED;
	uint64_t o, l;
	if (!cs_defect_round(off, len, m->sector, m->dev_bytes, &o, &l))
		return CS_DEFECT_IGNORED;
	uint64_t end = o + l;

	cs_defect_entry obs = {
		.offset = o,
		.length = l,
		.first_ns = now_ns,
		.last_ns = now_ns,
		.hits = 1,
		.worst_us = us_of(took_ns),
		.reason = (uint8_t)why,
		.seen = (uint8_t)(1u << why),
	};

	/* The first extent that ends at or after `o`: everything before it lies wholly before the
	 * observation with a gap, so cannot merge. */
	uint32_t lo = 0, hi = m->n;
	while (lo < hi) {
		uint32_t mid = lo + (hi - lo) / 2;
		if (m->e[mid].offset + m->e[mid].length < o)
			lo = mid + 1;
		else
			hi = mid;
	}
	uint32_t i = lo, j = lo;
	while (j < m->n && m->e[j].offset <= end)
		j++;

	if (j == i) {
		reserve(m, m->n + 1);
		memmove(&m->e[i + 1], &m->e[i], (size_t)(m->n - i) * sizeof *m->e);
		m->e[i] = obs;
		m->n++;
		if (m->n > CS_MAX_DEFECTS)
			coalesce_closest(m);
		return CS_DEFECT_NEW;
	}

	bool inside = j - i == 1 && o >= m->e[i].offset && end <= m->e[i].offset + m->e[i].length;
	bool was_healed = (m->e[i].flags & CS_DEFECT_F_HEALED) != 0;
	uint8_t was_reason = m->e[i].reason;
	/* Seen now, so `obs` carries no HEALED flag, and fold keeps HEALED only where both sides have
	 * it: whatever it folds into is not healed any more. */
	for (uint32_t k = i + 1; k < j; k++)
		fold(&m->e[i], &m->e[k]);
	fold(&m->e[i], &obs);
	if (j - i > 1) {
		memmove(&m->e[i + 1], &m->e[j], (size_t)(m->n - j) * sizeof *m->e);
		m->n -= j - i - 1;
	}
	/* A hit changes the counters only; anything an export or a verdict reads is worse (review of
	 * 28x: a SLOW extent read UNREADABLE, or a healed one bad again, inside its own bytes, is not
	 * a hit -- it must reach the disk and the rate like a widening). */
	if (inside && !was_healed && m->e[i].reason == was_reason)
		return CS_DEFECT_AGAIN;
	growth_note(m, now_ns);
	return CS_DEFECT_GREW;
}

static unsigned heal_inside(cs_defect_map *m, uint64_t off, uint64_t len, bool slow_only)
{
	uint64_t end;
	if (__builtin_add_overflow(off, len, &end))
		end = UINT64_MAX;
	unsigned changed = 0;
	for (uint32_t i = 0; i < m->n; i++) {
		cs_defect_entry *e = &m->e[i];
		if (e->offset < off || e->offset + e->length > end)
			continue;
		if (slow_only && e->seen != (1u << CS_DEFECT_SLOW))
			continue;
		if (!(e->flags & CS_DEFECT_F_HEALED)) {
			e->flags |= CS_DEFECT_F_HEALED;
			changed++;
		}
	}
	return changed;
}

unsigned cs_defect_heal(cs_defect_map *m, uint64_t off, uint64_t len)
{
	return heal_inside(m, off, len, false);
}

unsigned cs_defect_heal_slow(cs_defect_map *m, uint64_t off, uint64_t len)
{
	return heal_inside(m, off, len, true);
}

iso_err cs_defect_check(const cs_defect_entry *e, uint32_t n, uint32_t sector, uint64_t dev_bytes,
			char *err, size_t errsize)
{
	if (n > CS_MAX_DEFECTS)
		return iso_errf(err, errsize, ISO_ERR_CORRUPT,
				"the defect map has %u extents, more than the %u any build keeps", n,
				CS_MAX_DEFECTS);
	if (!cs_defect_sector_ok(sector))
		return iso_errf(err, errsize, ISO_ERR_CORRUPT,
				"the defect map's sector of %u bytes is not a power of two from 512 "
				"to 65536",
				sector);
	uint64_t prev_end = 0;
	for (uint32_t i = 0; i < n; i++) {
		const cs_defect_entry *x = &e[i];
		uint64_t end;
		const char *bad = NULL;
		if (!x->length)
			bad = "is empty";
		else if (__builtin_add_overflow(x->offset, x->length, &end) || end > dev_bytes)
			bad = "runs past the end of the device";
		else if (x->offset % sector || (x->length % sector && end != dev_bytes))
			bad = "is not on the map's sector boundaries";
		else if (i && x->offset < prev_end)
			bad = "overlaps or precedes the one before it";
		else if (x->reason < CS_DEFECT_UNREADABLE || x->reason >= CS_DEFECT_REASON_MAX ||
			 !(x->seen & (1u << x->reason)))
			bad = "names no reason this build knows";
		if (bad)
			return iso_errf(err, errsize, ISO_ERR_CORRUPT,
					"defect extent %u (%llu bytes at %llu) %s", i,
					(unsigned long long)x->length, (unsigned long long)x->offset,
					bad);
		prev_end = end;
	}
	return ISO_OK;
}

iso_err cs_defect_load(cs_defect_map *m, const cs_defect_head *h, const cs_defect_entry *e,
		       uint32_t n_root, char *err, size_t errsize)
{
	cs_defect_map_clear(m);
	if (memcmp(h->magic, CS_DEFECT_MAGIC, sizeof h->magic) != 0)
		return iso_errf(err, errsize, ISO_ERR_CORRUPT, "the defect map's head has no magic");
	if (h->version != CS_DEFECT_VERSION)
		return iso_errf(err, errsize, ISO_ERR_UNSUPPORTED,
				"the defect map is version %u and this build reads %u", h->version,
				CS_DEFECT_VERSION);
	if (h->n != n_root)
		return iso_errf(err, errsize, ISO_ERR_CORRUPT,
				"the defect map's head counts %u extents and its root %u", h->n,
				n_root);
	iso_err rc = cs_defect_check(e, n_root, h->sector, h->dev_bytes, err, errsize);
	if (rc != ISO_OK)
		return rc;
	m->sector = h->sector;
	m->dev_bytes = h->dev_bytes;
	m->coalesced = h->coalesced;
	reserve(m, n_root ? n_root : 1);
	if (n_root)
		memcpy(m->e, e, (size_t)n_root * sizeof *e);
	m->n = n_root;
	return ISO_OK;
}

void cs_defect_totals_of(const cs_defect_map *m, cs_defect_totals *out)
{
	memset(out, 0, sizeof *out);
	for (uint32_t i = 0; i < m->n; i++) {
		const cs_defect_entry *x = &m->e[i];
		if (x->last_ns > out->last_ns)
			out->last_ns = x->last_ns;
		if (x->flags & CS_DEFECT_F_HEALED) {
			out->healed++;
			continue;
		}
		out->extents++;
		out->bytes += x->length;
		if (x->reason < CS_DEFECT_REASON_MAX)
			out->by_reason[x->reason]++;
	}
}

uint64_t cs_defect_new_since(const cs_defect_map *m, uint64_t since_ns)
{
	uint64_t n = 0;
	for (uint32_t i = 0; i < m->n; i++)
		if (!(m->e[i].flags & CS_DEFECT_F_HEALED) && m->e[i].first_ns >= since_ns)
			n++;
	return n;
}

uint64_t cs_defect_grown_day(const cs_defect_map *m, uint64_t now_ns)
{
	uint64_t now_h = now_ns / CS_DEFECT_HOUR_NS, n = 0;
	for (uint64_t k = 0; k < CS_DEFECT_GROWTH_HOURS && k <= m->grew_hour; k++) {
		uint64_t h = m->grew_hour - k;
		if (h <= now_h && now_h - h < CS_DEFECT_GROWTH_HOURS)
			n += m->grew[h % CS_DEFECT_GROWTH_HOURS];
	}
	return n;
}

uint64_t cs_defect_day(const cs_defect_map *m, uint64_t now_ns)
{
	const uint64_t day = CS_DEFECT_GROWTH_HOURS * CS_DEFECT_HOUR_NS;
	return cs_defect_new_since(m, now_ns > day ? now_ns - day : 0) +
	       cs_defect_grown_day(m, now_ns);
}

/* ------------------------------------------------------------------ latency */

static unsigned lat_bucket(uint64_t us)
{
	if (us < 4)
		return (unsigned)us;
	unsigned e = 63u - (unsigned)__builtin_clzll(us); /* >= 2 */
	unsigned idx = 4u * (e - 1u) + (unsigned)((us >> (e - 2u)) & 3u);
	return idx < CS_LAT_BUCKETS ? idx : CS_LAT_BUCKETS - 1;
}

static uint64_t lat_upper(unsigned idx)
{
	if (idx < 4)
		return idx + 1;
	unsigned e = idx / 4u + 1u, sub = idx % 4u;
	return (uint64_t)(5u + sub) << (e - 2u);
}

static void lat_rotate(cs_lat_hist *h, uint64_t now_ns)
{
	if (!h->window_ns) {
		h->window_ns = now_ns ? now_ns : 1;
		return;
	}
	if (now_ns - h->window_ns < CS_LAT_WINDOW_NS)
		return;
	/* One window gone: the current is the previous. Two or more: both are stale. */
	if (now_ns - h->window_ns < 2 * CS_LAT_WINDOW_NS) {
		memcpy(h->prev, h->cur, sizeof h->prev);
		h->prev_n = h->cur_n;
	} else {
		memset(h->prev, 0, sizeof h->prev);
		h->prev_n = 0;
	}
	memset(h->cur, 0, sizeof h->cur);
	h->cur_n = 0;
	h->window_ns = now_ns;
}

void cs_lat_note(cs_lat_hist *h, uint64_t took_ns, uint64_t now_ns)
{
	lat_rotate(h, now_ns);
	h->cur[lat_bucket(took_ns / 1000u)]++;
	h->cur_n++;
}

/*
 * cs_lat_count
 *		The operations noted in the current and the previous window, after rotating to
 *		`now_ns` as cs_lat_quantile_us does, so the two read the same windows.
 */
uint64_t cs_lat_count(cs_lat_hist *h, uint64_t now_ns)
{
	lat_rotate(h, now_ns);
	return h->cur_n + h->prev_n;
}

uint64_t cs_lat_quantile_us(cs_lat_hist *h, double q, uint64_t now_ns)
{
	lat_rotate(h, now_ns);
	uint64_t total = h->cur_n + h->prev_n;
	if (!total)
		return 0;
	double want = q * (double)total;
	uint64_t target = (uint64_t)want;
	if ((double)target < want)
		target++;
	if (!target)
		target = 1;
	uint64_t seen = 0;
	for (unsigned i = 0; i < CS_LAT_BUCKETS; i++) {
		seen += h->cur[i] + h->prev[i];
		if (seen >= target)
			return lat_upper(i);
	}
	return lat_upper(CS_LAT_BUCKETS - 1);
}

/* ------------------------------------------------------------------ identity */

/* The first line of `path`, trimmed of surrounding blanks, into `out`. Empty when unreadable. */
static void read_trimmed(const char *path, char *out, size_t outsize)
{
	out[0] = '\0';
	FILE *f = fopen(path, "r");
	if (!f)
		return;
	char buf[256];
	size_t got = fread(buf, 1, sizeof buf - 1, f);
	fclose(f);
	buf[got] = '\0';
	char *s = buf;
	while (*s == ' ' || *s == '\t' || *s == '\n' || *s == '\r')
		s++;
	size_t len = strcspn(s, "\n\r");
	while (len && (s[len - 1] == ' ' || s[len - 1] == '\t'))
		len--;
	s[len] = '\0';
	iso_strlcpy(out, s, outsize);
}

/* A SCSI unit serial number page (VPD 0x80): four header bytes, the page length in the fourth, and
 * the serial as ASCII, often padded with blanks. */
static void read_vpd80(const char *path, char *out, size_t outsize)
{
	out[0] = '\0';
	FILE *f = fopen(path, "rb");
	if (!f)
		return;
	uint8_t buf[256];
	size_t got = fread(buf, 1, sizeof buf, f);
	fclose(f);
	if (got < 4 || buf[1] != 0x80)
		return;
	size_t len = buf[3];
	if (len > got - 4)
		len = got - 4;
	char s[256];
	size_t k = 0;
	for (size_t i = 0; i < len; i++)
		if (buf[4 + i] > ' ' && buf[4 + i] < 0x7f)
			s[k++] = (char)buf[4 + i];
	s[k] = '\0';
	iso_strlcpy(out, s, outsize);
}

bool cs_identity_sysfs(const char *sysfs_root, unsigned major, unsigned minor, cs_dev_identity *out)
{
	char node[PATH_MAX], real[PATH_MAX], path[PATH_MAX + 32];
	snprintf(node, sizeof node, "%s/dev/block/%u:%u", sysfs_root, major, minor);
	if (!realpath(node, real))
		return false;

	/* A partition's node holds `partition` and `start` (in 512-byte units, whatever the
	 * sector); its disk is the directory above it, and the disk is what has a wwn. */
	snprintf(path, sizeof path, "%s/partition", real);
	char disk[PATH_MAX];
	iso_strlcpy(disk, real, sizeof disk);
	if (access(path, F_OK) == 0) {
		char start[32];
		snprintf(path, sizeof path, "%s/start", real);
		read_trimmed(path, start, sizeof start);
		out->part_start = strtoull(start, NULL, 10) * 512u;
		char *slash = strrchr(disk, '/');
		if (slash)
			*slash = '\0';
	}

	cs_identity_of_disk_dir(disk, out);
	return true;
}

/*
 * cs_identity_of_disk_dir
 *		The wwn and serial a whole disk publishes in its sysfs directory `disk_dir`.
 *
 * `disk_dir` is the disk's own directory (a realpath under /sys/devices, or a test's tree), not a
 * partition's. Fields the disk does not publish are left as they were, so a caller that zeroed
 * `out` reads an empty string as "not published". The storage SMART sampler uses it to check
 * that the drive smartctl answered for is the one the device number led to (plan 28-se2).
 */
void cs_identity_of_disk_dir(const char *disk_dir, cs_dev_identity *out)
{
	char path[PATH_MAX + 32];

	/* SCSI and SATA disks publish it under device/, NVMe namespaces beside it. */
	snprintf(path, sizeof path, "%s/device/wwid", disk_dir);
	read_trimmed(path, out->wwn, sizeof out->wwn);
	if (!out->wwn[0]) {
		snprintf(path, sizeof path, "%s/wwid", disk_dir);
		read_trimmed(path, out->wwn, sizeof out->wwn);
	}
	snprintf(path, sizeof path, "%s/device/serial", disk_dir);
	read_trimmed(path, out->serial, sizeof out->serial);
	if (!out->serial[0]) {
		snprintf(path, sizeof path, "%s/device/vpd_pg80", disk_dir);
		read_vpd80(path, out->serial, sizeof out->serial);
	}
}

iso_err cs_identity_of_fd(int fd, cs_dev_identity *out)
{
	memset(out, 0, sizeof *out);
	struct stat st;
	if (fd < 0 || fstat(fd, &st) != 0)
		return fd < 0 ? ISO_ERR_INVAL : iso_err_from_errno(errno);
	if (!S_ISBLK(st.st_mode)) {
		out->size = (uint64_t)st.st_size;
		return ISO_OK;
	}
	out->block_device = true;
	int logical = 0, physical = 0;
	uint64_t bytes = 0;
	if (ioctl(fd, BLKSSZGET, &logical) == 0 && logical > 0)
		out->logical = (uint32_t)logical;
	if (ioctl(fd, BLKPBSZGET, &physical) == 0 && physical > 0)
		out->physical = (uint32_t)physical;
	if (ioctl(fd, BLKGETSIZE64, &bytes) == 0)
		out->size = bytes;
	cs_identity_sysfs("/sys", major(st.st_rdev), minor(st.st_rdev), out);
	return ISO_OK;
}

bool cs_identity_same(const cs_dev_identity *learned, const cs_dev_identity *now, char *why,
		      size_t whysize)
{
	/* A file can grow (a preallocated device extended); what lay on it before still does. */
	bool grown_file = !learned->block_device && !now->block_device && now->size > learned->size;
	if (learned->size != now->size && !grown_file) {
		if (why)
			snprintf(why, whysize, "the map was learned on a device of %llu bytes and this "
					       "one has %llu",
				 (unsigned long long)learned->size, (unsigned long long)now->size);
		return false;
	}
	if (learned->wwn[0] && now->wwn[0] && strcmp(learned->wwn, now->wwn) != 0) {
		if (why)
			snprintf(why, whysize, "the map was learned on wwn %s and this drive is %s",
				 learned->wwn, now->wwn);
		return false;
	}
	if (learned->serial[0] && now->serial[0] && strcmp(learned->serial, now->serial) != 0) {
		if (why)
			snprintf(why, whysize,
				 "the map was learned on serial %s and this drive is serial %s",
				 learned->serial, now->serial);
		return false;
	}
	/* wwn and serial are the parent disk's: a store copied from one partition onto another of
	 * the same size on that disk passes both (review of 28x). */
	if (learned->part_start && now->part_start && learned->part_start != now->part_start) {
		if (why)
			snprintf(why, whysize,
				 "the map was learned on the partition starting at byte %llu of its disk "
				 "and this one starts at byte %llu",
				 (unsigned long long)learned->part_start,
				 (unsigned long long)now->part_start);
		return false;
	}
	return true;
}

bool cs_identity_confirms(const cs_dev_identity *learned, const cs_dev_identity *now, char *why,
			  size_t whysize)
{
	if (!cs_identity_same(learned, now, why, whysize))
		return false;
	const char *missing = learned->wwn[0] && !now->wwn[0]	    ? "wwn"
			      : learned->serial[0] && !now->serial[0] ? "serial"
								      : NULL;
	if (missing) {
		if (why)
			snprintf(why, whysize,
				 "the map was learned on %s %s and this device has none to compare",
				 missing, missing[0] == 'w' ? learned->wwn : learned->serial);
		return false;
	}
	if (learned->part_start != now->part_start) {
		if (why)
			snprintf(why, whysize,
				 "the map was learned at byte %llu of its disk and this device starts at "
				 "byte %llu",
				 (unsigned long long)learned->part_start,
				 (unsigned long long)now->part_start);
		return false;
	}
	return true;
}

void cs_identity_to_head(const cs_dev_identity *id, cs_defect_head *h)
{
	memset(h->wwn, 0, sizeof h->wwn);
	memset(h->serial, 0, sizeof h->serial);
	iso_strlcpy(h->wwn, id->wwn, sizeof h->wwn);
	iso_strlcpy(h->serial, id->serial, sizeof h->serial);
	h->dev_bytes = id->size;
	h->part_start = id->part_start;
	h->logical_sector = id->logical;
	h->sector_source = id->physical ? 1 : 0;
}

void cs_identity_from_head(const cs_defect_head *h, cs_dev_identity *id)
{
	memset(id, 0, sizeof *id);
	memcpy(id->wwn, h->wwn, sizeof h->wwn);
	id->wwn[sizeof id->wwn - 1] = '\0';
	memcpy(id->serial, h->serial, sizeof h->serial);
	id->serial[sizeof id->serial - 1] = '\0';
	id->size = h->dev_bytes;
	id->part_start = h->part_start;
	id->logical = h->logical_sector;
	id->physical = h->sector_source ? h->sector : 0;
	id->block_device = h->sector_source != 0;
}
