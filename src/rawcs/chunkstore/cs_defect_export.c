/* SPDX-License-Identifier: AGPL-3.0-only */
/* The defect map leaving the node (plan 28x): json, an e2fsprogs bad-block list, a dm table.
 *
 * The user's case: a drive leaves the cluster with a few weak spots and is to be used as a plain
 * disk. The map says where the spots are; a device-mapper table of linear segments around them
 * gives a block device that never touches one, and `mke2fs -l` takes the same list in its own form.
 * Both are only as safe as the list, so the emitters are strict where it costs nothing: every range
 * is widened by a margin (a weak area is rarely one sector, and the map's extent is the I/O that met
 * it, not the sector), rounded out, never in, and a map that belongs to another drive is refused.
 */
#include "chunkstore/cs_defect.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "common/hex.h"
#include "crypto/digest.h"

/* ------------------------------------------------------------------ json */

static void json_str(iso_strbuf *out, const char *key, const char *val, bool comma)
{
	iso_strbuf_addf(out, "\"%s\":", key);
	iso_strbuf_json(out, val, strlen(val));
	if (comma)
		iso_strbuf_add(out, ",", 1);
}

static void json_u64(iso_strbuf *out, const char *key, uint64_t v, bool comma)
{
	iso_strbuf_addf(out, "\"%s\":%llu%s", key, (unsigned long long)v, comma ? "," : "");
}

static void json_identity(iso_strbuf *out, const cs_dev_identity *id)
{
	iso_strbuf_add(out, "{", 1);
	json_str(out, "wwn", id->wwn, true);
	json_str(out, "serial", id->serial, true);
	json_u64(out, "size_bytes", id->size, true);
	json_u64(out, "partition_start", id->part_start, true);
	json_u64(out, "physical_sector", id->physical, true);
	json_u64(out, "logical_sector", id->logical, true);
	json_str(out, "sector_source", id->physical ? "device" : "file", false);
	iso_strbuf_add(out, "}", 1);
}

static const char *retired_reason(uint8_t r)
{
	return r == 1 ? "slow" : r == 2 ? "io-error" : "unknown";
}

void cs_defect_json(const cs_defect_doc *d, iso_strbuf *out)
{
	iso_strbuf_add(out, "{", 1);
	json_str(out, "format", "isod-defect-map", true);
	json_u64(out, "version", 1, true);
	json_str(out, "device", d->device ? d->device : "", true);
	iso_strbuf_str(out, "\"drive\":");
	json_identity(out, &d->now);
	iso_strbuf_str(out, ",\"learned_on\":");
	json_identity(out, &d->learned);
	iso_strbuf_addf(out, ",\"identity_matches\":%s,",
			cs_identity_confirms(&d->learned, &d->now, NULL, 0) ? "true" : "false");
	json_u64(out, "map_sector", d->sector, true);
	json_u64(out, "coalesced", d->coalesced, true);

	uint64_t bytes = 0, healed = 0, live = 0;
	iso_strbuf_str(out, "\"extents\":[");
	for (uint32_t i = 0; i < d->n; i++) {
		const cs_defect_entry *x = &d->e[i];
		bool h = (x->flags & CS_DEFECT_F_HEALED) != 0;
		healed += h;
		if (!h) {
			live++;
			bytes += x->length;
		}
		iso_strbuf_addf(out, "%s{", i ? "," : "");
		json_u64(out, "offset", x->offset, true);
		json_u64(out, "length", x->length, true);
		json_str(out, "reason", cs_defect_reason_name(x->reason), true);
		iso_strbuf_str(out, "\"seen\":[");
		bool first = true;
		for (unsigned r = CS_DEFECT_UNREADABLE; r < CS_DEFECT_REASON_MAX; r++)
			if (x->seen & (1u << r)) {
				iso_strbuf_addf(out, "%s\"%s\"", first ? "" : ",",
						cs_defect_reason_name(r));
				first = false;
			}
		iso_strbuf_str(out, "],");
		json_u64(out, "first_seen_ns", x->first_ns, true);
		json_u64(out, "last_seen_ns", x->last_ns, true);
		json_u64(out, "hits", x->hits, true);
		json_u64(out, "worst_us", x->worst_us, true);
		iso_strbuf_addf(out, "\"healed\":%s}", h ? "true" : "false");
	}
	iso_strbuf_str(out, "],\"retired\":[");
	for (uint32_t i = 0; i < d->n_retired; i++) {
		const cs_defect_span *r = &d->retired[i];
		iso_strbuf_addf(out, "%s{", i ? "," : "");
		json_u64(out, "offset", r->offset, true);
		json_u64(out, "length", r->length, true);
		json_str(out, "reason", retired_reason(r->reason), true);
		json_u64(out, "since_ns", r->since_ns, true);
		json_u64(out, "strikes", r->strikes, false);
		iso_strbuf_add(out, "}", 1);
	}
	iso_strbuf_str(out, "],\"totals\":{");
	json_u64(out, "extents", live, true);
	json_u64(out, "bytes", bytes, true);
	json_u64(out, "healed", healed, true);
	json_u64(out, "retired", d->n_retired, false);
	iso_strbuf_str(out, "}}\n");
}

/* ------------------------------------------------------------------ the ranges to skip */

typedef struct {
	uint64_t lo, hi;
} span;

static int span_cmp(const void *a, const void *b)
{
	const span *x = a, *y = b;
	return x->lo < y->lo ? -1 : x->lo > y->lo ? 1 : 0;
}

/* Every extent and retired region as [lo, hi), widened by `margin`, rounded out to `align`, clipped
 * to `end`, sorted and coalesced. Returns how many; `*out` is the caller's to free. */
static uint32_t skip_spans(const cs_defect_doc *d, uint64_t margin, uint64_t align, uint64_t end,
			   span **out)
{
	uint32_t cap = d->n + d->n_retired;
	span *s = iso_xcalloc(cap ? cap : 1, sizeof *s);
	uint32_t n = 0;
	for (uint32_t i = 0; i < cap; i++) {
		uint64_t off = i < d->n ? d->e[i].offset : d->retired[i - d->n].offset;
		uint64_t len = i < d->n ? d->e[i].length : d->retired[i - d->n].length;
		uint64_t lo = off > margin ? off - margin : 0;
		uint64_t hi;
		if (__builtin_add_overflow(off, len, &hi) || __builtin_add_overflow(hi, margin, &hi))
			hi = UINT64_MAX;
		lo -= lo % align;
		if (hi % align) {
			uint64_t up = hi + (align - hi % align);
			hi = up < hi ? UINT64_MAX : up;
		}
		if (lo >= end)
			continue;
		if (hi > end)
			hi = end;
		s[n++] = (span){ lo, hi };
	}
	qsort(s, n, sizeof *s, span_cmp);
	uint32_t k = 0;
	for (uint32_t i = 0; i < n; i++) {
		if (k && s[i].lo <= s[k - 1].hi) {
			if (s[i].hi > s[k - 1].hi)
				s[k - 1].hi = s[i].hi;
		} else {
			s[k++] = s[i];
		}
	}
	*out = s;
	return k;
}

/* ------------------------------------------------------------------ badblocks */

iso_err cs_defect_badblocks(const cs_defect_doc *d, uint32_t block, iso_strbuf *out, char *err,
			    size_t errsize)
{
	if (block < 512 || (block & (block - 1)) || block > 65536)
		return iso_errf(err, errsize, ISO_ERR_INVAL,
				"a %u-byte block is not one mke2fs makes: give -b 1024, 2048 or "
				"4096",
				block);
	uint64_t end = d->now.size;
	if (end % block)
		end += block - end % block;
	span *s;
	uint32_t n = skip_spans(d, 0, block, end, &s);
	/* Checked before a line is written, so a refusal leaves nothing half-printed. */
	uint64_t last = n ? (s[n - 1].hi - 1) / block : 0;
	if (last > UINT32_MAX) {
		uint64_t need = block;
		while (need < 65536 && (s[n - 1].hi - 1) / need > UINT32_MAX)
			need *= 2;
		free(s);
		return iso_errf(err, errsize, ISO_ERR_RANGE,
				"block %llu does not fit the 32 bits e2fsprogs keeps bad blocks in; "
				"use -b %llu",
				(unsigned long long)last, (unsigned long long)need);
	}
	/* A coalesced map can hold extents of terabytes: listed block by block that is billions of
	 * lines held in memory (on a node's home loop, for /admin/defects), and no filesystem keeps
	 * such a list. Counted first, refused past the bound, before a line. */
	uint64_t lines = 0;
	for (uint32_t i = 0; i < n; i++)
		lines += s[i].hi / block - s[i].lo / block;
	if (lines > CS_BADBLOCKS_MAX) {
		free(s);
		return iso_errf(err, errsize, ISO_ERR_RANGE,
				"the map covers %llu blocks of %u bytes, more than the %u a bad-block "
				"list is written for; use --format dmsetup, which skips them as "
				"ranges",
				(unsigned long long)lines, block, CS_BADBLOCKS_MAX);
	}
	for (uint32_t i = 0; i < n; i++)
		for (uint64_t b = s[i].lo / block; b < s[i].hi / block; b++)
			iso_strbuf_addf(out, "%llu\n", (unsigned long long)b);
	free(s);
	return ISO_OK;
}

/* ------------------------------------------------------------------ dmsetup */

void cs_dm_opts_defaults(cs_dm_opts *o)
{
	memset(o, 0, sizeof *o);
	o->margin = 1024ull * 1024ull;
	o->align = 1024ull * 1024ull;
}

iso_err cs_defect_dmsetup(const cs_defect_doc *d, const cs_dm_opts *o, iso_strbuf *out,
			  cs_dm_result *res, char *err, size_t errsize)
{
	memset(res, 0, sizeof *res);
	uint64_t unit = d->now.logical > 512 ? d->now.logical : 512;
	if (!o->align || o->align % unit)
		return iso_errf(err, errsize, ISO_ERR_INVAL,
				"--align %llu is not a multiple of the device's %llu-byte logical "
				"sector; dm refuses a segment that is not",
				(unsigned long long)o->align, (unsigned long long)unit);
	if (!d->device || !d->device[0] || strpbrk(d->device, " \t\n"))
		return iso_errf(err, errsize, ISO_ERR_INVAL,
				"the device must be named by a path without blanks for a dm table");
	char why[256] = "";
	/* Compared even when forced, so a forced table says whose map it carries. */
	if (!cs_identity_confirms(&d->learned, &d->now, why, sizeof why) && !o->force)
		return iso_errf(err, errsize, ISO_ERR_PERM,
				"%s is not the drive its defect map was learned on: %s. The map "
				"belongs to the platter, not to the data copied from it; --force if you "
				"know better",
				d->device, why);
	if (!o->force && d->n + d->n_retired == 0)
		return iso_errf(err, errsize, ISO_ERR_NOTFOUND,
				"nothing to skip: the defect map of %s is empty, so use the drive whole "
				"(--force writes a table of one segment anyway)",
				d->device);

	uint64_t end = d->now.size - d->now.size % o->align;
	span *s;
	uint32_t n = skip_spans(d, o->margin, o->align, end, &s);

	iso_strbuf body = ISO_STRBUF_INIT;
	uint64_t cursor = 0, lstart = 0;
	for (uint32_t i = 0; i <= n; i++) {
		uint64_t lo = i < n ? s[i].lo : end;
		if (lo > cursor) {
			uint64_t len = lo - cursor;
			iso_strbuf_addf(&body, "%llu %llu linear %s %llu\n",
					(unsigned long long)(lstart / 512), (unsigned long long)(len / 512),
					d->device, (unsigned long long)(cursor / 512));
			lstart += len;
			res->segments++;
		}
		if (i < n) {
			res->skipped_bytes += s[i].hi - s[i].lo;
			if (s[i].hi > cursor)
				cursor = s[i].hi;
		}
	}
	res->skipped_ranges = n;
	res->usable_bytes = lstart;
	free(s);
	if (!res->segments) {
		iso_strbuf_free(&body);
		return iso_errf(err, errsize, ISO_ERR_RANGE,
				"the margins and alignment leave nothing of %s usable; a smaller "
				"--margin or --align would",
				d->device);
	}

	uint8_t digest[ISO_DIGEST_MAX_LEN];
	iso_digest_buf(ISO_DIGEST_SHA256, body.p, body.len, digest);
	iso_hex_encode(res->sha256, sizeof res->sha256, digest, 32);

	uint64_t by[CS_DEFECT_REASON_MAX] = { 0 }, healed = 0;
	for (uint32_t i = 0; i < d->n; i++) {
		if (d->e[i].flags & CS_DEFECT_F_HEALED)
			healed++;
		else if (d->e[i].reason < CS_DEFECT_REASON_MAX)
			by[d->e[i].reason]++;
	}
	iso_strbuf_addf(out,
			"# isod defect map as a dm-linear table (plan 28x): dmsetup create NAME < "
			"this-file\n"
			"# device %s wwn %s serial %s size %llu bytes, sector %u (logical %u)\n",
			d->device, d->now.wwn[0] ? d->now.wwn : "-",
			d->now.serial[0] ? d->now.serial : "-", (unsigned long long)d->now.size,
			d->now.physical ? d->now.physical : d->sector, d->now.logical);
	if (why[0])
		iso_strbuf_addf(out, "# FORCED: %s\n", why);
	iso_strbuf_addf(out,
			"# extents %u (unreadable %llu, write-failed %llu, slow %llu, healed %llu), "
			"retired regions %u%s\n",
			d->n, (unsigned long long)by[CS_DEFECT_UNREADABLE],
			(unsigned long long)by[CS_DEFECT_WRITE_FAILED],
			(unsigned long long)by[CS_DEFECT_SLOW], (unsigned long long)healed,
			d->n_retired,
			d->coalesced ? ", COALESCED: the drive shed more defects than the map keeps "
				       "apart"
				     : "");
	iso_strbuf_addf(out,
			"# margin %llu align %llu: %llu bytes skipped in %u ranges; %llu bytes usable "
			"in %u segments\n"
			"# sha256 %s of the lines below that do not start with #\n",
			(unsigned long long)o->margin, (unsigned long long)o->align,
			(unsigned long long)res->skipped_bytes, res->skipped_ranges,
			(unsigned long long)res->usable_bytes, res->segments, res->sha256);
	iso_strbuf_add(out, body.p, body.len);
	iso_strbuf_free(&body);
	return ISO_OK;
}
