/* SPDX-License-Identifier: AGPL-3.0-only */
/*-------------------------------------------------------------------------
 *
 * cs_zoned_seam.c
 *	  ISO_TEST_ZONED_DEVS: which devices a debug build opens as simulated
 *	  host-managed SMR drives, and how.
 *
 * INTERFACE ROUTINES
 *		cs_zoned_seam_spec	- the variable's value in a debug build, NULL otherwise
 *		cs_zoned_seam_match	- check a whole spec and find the entry naming a path
 *		cs_zoned_seam_probe	- the probe answer the seam fakes for a path
 *
 * NOTES
 *	  A tier-2 cluster runs on image files, and an image file is never zoned. The
 *	  seam is how the node's own paths -- its opens, its kills, its restarts -- meet
 *	  the write rules of cs_io_zoned.c anyway (plan 3b-4, z2). The variable is a
 *	  `;`-separated list of entries `<path-glob>=<zone_mib>:<conv>:<max_open>:<reads>`,
 *	  where `reads` is `zeroes`, `stale` or `error` (what a read above a write pointer
 *	  returns). The first entry whose glob matches a device's path (fnmatch, no flags)
 *	  says how that device is wrapped; a path no entry names is opened as it is. A
 *	  `max_open` above 0 wraps the device with ZBC limits (the drive closes a zone to
 *	  open another past that many, as a real SMR drive does); 0 only counts, and the
 *	  probe then answers the 128 a drive of today reports (plan 3b-4-z10).
 *
 *	  The wrap keeps its state beside the image, in `<image>.zones` and
 *	  `<image>.zones.log`: the write pointers and the events since the last flush, which
 *	  is what lets a killed node reopen where it was and a recorded cut be applied at
 *	  the next open. The harness owns those two files with the image.
 *
 *	  Every entry is checked on every call, not only up to the one that matches, so a
 *	  typo in an entry that names another node's devices is refused on every node
 *	  rather than silently leaving a device unwrapped -- a seam that quietly does
 *	  nothing makes every zoned test pass for the wrong reason.
 *
 *	  Only a debug build reads the variable (cs_zoned_seam_spec answers NULL in a
 *	  release build); the parser itself is built in both, so the unit suite checks it
 *	  wherever it runs. Where the spec is applied is the callers' business: storage's
 *	  open_device wraps the pread backend, `isod device init` formats through the same
 *	  wrap, a cs_tool command that writes opens through it too (open_seam_writable; a
 *	  plain write lands above a pointer the sidecar never moves, and the node reads it
 *	  as zeroes, #1314), and cs_io_probe fakes only its answer, which is all a metadata
 *	  vdev sees.
 *
 *-------------------------------------------------------------------------
 */
#include "chunkstore/cs_io.h"

#include <errno.h>
#include <fnmatch.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "common/util.h"

/* The longest entry the parser copies to split; longer is refused, not truncated. */
#define SEAM_ENTRY_MAX 1024

/*
 * cs_zoned_seam_spec
 *		The value of ISO_TEST_ZONED_DEVS, or NULL.
 *
 * NULL in a release build whatever the environment holds, and NULL when the variable is unset
 * or empty. The pointer is the environment's own and stays valid until something changes it.
 */
const char *cs_zoned_seam_spec(void)
{
#ifdef ISO_DEBUG
	const char *v = getenv(ISO_TEST_ZONED_DEVS_ENV);
	return v && *v ? v : NULL;
#else
	return NULL;
#endif
}

/* A whole unsigned decimal number in [lo, hi]; false otherwise. */
static bool seam_uint(const char *s, uint64_t lo, uint64_t hi, uint64_t *out)
{
	if (!s || s[0] < '0' || s[0] > '9')
		return false;
	char *end = NULL;
	errno = 0;
	unsigned long long v = strtoull(s, &end, 10);
	if (errno || *end || v < lo || v > hi)
		return false;
	*out = v;
	return true;
}

/*
 * Parse one entry, already copied into the writable `e`, into `out` (opts only; the state path
 * is the caller's) and its glob into `*glob`, which points into `e`. False, with `err` naming
 * the entry and the field and how to write it, when it does not parse.
 */
static bool seam_entry(char *e, const char **glob, cs_zoned_seam *out, char *err, size_t errsize)
{
	char *eq = strrchr(e, '=');
	if (!eq || eq == e) {
		snprintf(err, errsize,
			 "%s: the entry \"%s\" has no <path-glob>= in front; write "
			 "<path-glob>=<zone_mib>:<conv>:<max_open>:zeroes|stale|error",
			 ISO_TEST_ZONED_DEVS_ENV, e);
		return false;
	}
	*eq = '\0';
	*glob = e;

	char *f[4];
	char *p = eq + 1;
	int n = 0;
	/*
	 * The fourth field is not split: a colon left in it means a fifth field, which is
	 * refused below rather than silently dropped.
	 */
	while (n < 4) {
		f[n++] = p;
		if (n == 4)
			break;
		char *c = strchr(p, ':');
		if (!c)
			break;
		*c = '\0';
		p = c + 1;
	}
	uint64_t zone_mib, conv, max_open;
	const char *why = NULL;
	if (n != 4 || strchr(f[3], ':'))
		why = "has not exactly four fields after the '='";
	else if (!seam_uint(f[0], 1, 1u << 20, &zone_mib) || (zone_mib & (zone_mib - 1)))
		why = "has a zone size that is not a power of two from 1 to 1048576 MiB";
	else if (!seam_uint(f[1], 0, 1u << 20, &conv))
		why = "has a conventional-zone count that is not a number up to 1048576";
	else if (!seam_uint(f[2], 0, 1u << 20, &max_open))
		why = "has a max-open count that is not a number up to 1048576";
	if (why) {
		snprintf(err, errsize,
			 "%s: the entry for \"%s\" %s; write "
			 "<path-glob>=<zone_mib>:<conv>:<max_open>:zeroes|stale|error",
			 ISO_TEST_ZONED_DEVS_ENV, e, why);
		return false;
	}
	cs_zoned_reads reads;
	if (strcmp(f[3], "zeroes") == 0) {
		reads = CS_ZONED_READ_ZEROES;
	} else if (strcmp(f[3], "stale") == 0) {
		reads = CS_ZONED_READ_STALE;
	} else if (strcmp(f[3], "error") == 0) {
		reads = CS_ZONED_READ_ERROR;
	} else {
		snprintf(err, errsize,
			 "%s: the entry for \"%s\" says reads are \"%s\"; write zeroes, stale "
			 "or error",
			 ISO_TEST_ZONED_DEVS_ENV, e, f[3]);
		return false;
	}

	memset(&out->opts, 0, sizeof out->opts);
	out->opts.zone_bytes = zone_mib << 20;
	out->opts.conventional_zones = conv;
	out->opts.model = CS_ZONED_HOST_MANAGED;
	out->opts.max_open_zones = (uint32_t)max_open;
	/*
	 * A limit the entry names is a limit the drive keeps: ZBC's, which closes the least
	 * recently written zone it did not open explicitly to make room (plan 3b-4-z10). 0 keeps
	 * the counting-only NONE, so every entry written before z10 behaves as it did.
	 */
	out->opts.limits = max_open ? CS_ZONED_LIMITS_ZBC : CS_ZONED_LIMITS_NONE;
	out->opts.reads_above_wp = reads;
	return true;
}

/*
 * cs_zoned_seam_match
 *		Check every entry of `spec` and find the first whose glob matches `path`.
 *
 * Returns ISO_OK with `*matched` saying whether one did; when it did, `out->opts` holds the
 * wrap's geometry and reads, and `out->opts.state_path` points at `out->state`, which holds
 * `<path>.zones` (so `out` must outlive the wrap call it is passed to). Returns ISO_ERR_INVAL,
 * with `err` naming the entry and how to write it, when any entry does not parse or the state
 * path would not fit; `*matched` is then false. A NULL or empty spec matches nothing. An empty
 * `path` checks the spec alone. `out` may be NULL for that too.
 */
iso_err cs_zoned_seam_match(const char *spec, const char *path, cs_zoned_seam *out,
			    bool *matched, char *err, size_t errsize)
{
	char scratch_err[16];
	if (!err || !errsize) {
		err = scratch_err;
		errsize = sizeof scratch_err;
	}
	err[0] = '\0';
	*matched = false;
	if (!spec || !*spec)
		return ISO_OK;

	cs_zoned_seam tmp;
	bool found = false;
	const char *p = spec;
	while (*p) {
		const char *end = strchr(p, ';');
		size_t len = end ? (size_t)(end - p) : strlen(p);
		if (len == 0) {
			/* An empty entry (a trailing ';', or ';;') is harmless; skip it. */
			p += end ? 1 : 0;
			continue;
		}
		if (len >= SEAM_ENTRY_MAX) {
			snprintf(err, errsize, "%s: an entry is %zu bytes, longer than %d",
				 ISO_TEST_ZONED_DEVS_ENV, len, SEAM_ENTRY_MAX - 1);
			return ISO_ERR_INVAL;
		}
		char e[SEAM_ENTRY_MAX];
		memcpy(e, p, len);
		e[len] = '\0';
		const char *glob = NULL;
		if (!seam_entry(e, &glob, &tmp, err, errsize))
			return ISO_ERR_INVAL;
		if (!found && path && *path && fnmatch(glob, path, 0) == 0) {
			found = true;
			if (out) {
				int w = snprintf(out->state, sizeof out->state, "%s.zones", path);
				if (w < 0 || (size_t)w >= sizeof out->state) {
					snprintf(err, errsize,
						 "%s: the state path for %.64s%s is longer than "
						 "%zu bytes; use a shorter path",
						 ISO_TEST_ZONED_DEVS_ENV, path,
						 strlen(path) > 64 ? "..." : "",
						 sizeof out->state - 1);
					return ISO_ERR_INVAL;
				}
				out->opts = tmp.opts;
				out->opts.state_path = out->state;
#ifdef ISO_DEBUG
				out->opts.flushes_lie =
					getenv(ISO_TEST_ZONED_FLUSHES_LIE_ENV) != NULL;
#endif
			}
		}
		p += len + (end ? 1 : 0);
	}
	*matched = found;
	return ISO_OK;
}

/*
 * cs_zoned_seam_probe
 *		Fake a probe's zoned answer for `path`, as ISO_TEST_ZONED_DEVS says.
 *
 * Overwrites the zoned fields of `info` (model, zone size and count, conventional zones and the
 * open limit) when the seam names `path`, and leaves `info` alone otherwise -- also when the
 * spec does not parse, since a probe has nowhere to refuse it and the open that follows does.
 * Returns whether it changed anything. Does nothing in a release build.
 */
bool cs_zoned_seam_probe(const char *path, cs_io_probe_info *info)
{
	const char *spec = cs_zoned_seam_spec();
	if (!spec)
		return false;
	cs_zoned_seam seam;
	bool matched = false;
	if (cs_zoned_seam_match(spec, path, &seam, &matched, NULL, 0) != ISO_OK || !matched)
		return false;
	info->zoned = CS_ZONED_HOST_MANAGED;
	info->zone_bytes = seam.opts.zone_bytes;
	info->zone_count = info->size / seam.opts.zone_bytes;
	info->conventional_zones = seam.opts.conventional_zones;
	info->max_open_zones = seam.opts.max_open_zones ? seam.opts.max_open_zones : 128;
	return true;
}
