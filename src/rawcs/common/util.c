/* SPDX-License-Identifier: AGPL-3.0-only */
#include "common/util.h"

#include <ctype.h>
#include <errno.h>
#include <unistd.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <dirent.h>
#include <fcntl.h>
#include <sys/random.h>
#include <sys/resource.h>
#include <sys/stat.h>

#include "common/log.h"

/* ------------------------------------------------------------------ errors */

iso_err iso_errf(char *err, size_t errsize, iso_err rc, const char *fmt, ...)
{
	if (err && errsize) {
		va_list ap;
		va_start(ap, fmt);
		vsnprintf(err, errsize, fmt, ap);
		va_end(ap);
	}
	return rc;
}

const char *iso_strerr(int err)
{
	switch ((iso_err)err) {
	case ISO_OK:
		return "ISO_OK";
	case ISO_ERR_NOMEM:
		return "ISO_ERR_NOMEM";
	case ISO_ERR_INVAL:
		return "ISO_ERR_INVAL";
	case ISO_ERR_IO:
		return "ISO_ERR_IO";
	case ISO_ERR_NOTFOUND:
		return "ISO_ERR_NOTFOUND";
	case ISO_ERR_EXISTS:
		return "ISO_ERR_EXISTS";
	case ISO_ERR_CORRUPT:
		return "ISO_ERR_CORRUPT";
	case ISO_ERR_FULL:
		return "ISO_ERR_FULL";
	case ISO_ERR_AGAIN:
		return "ISO_ERR_AGAIN";
	case ISO_ERR_TIMEOUT:
		return "ISO_ERR_TIMEOUT";
	case ISO_ERR_CLOSED:
		return "ISO_ERR_CLOSED";
	case ISO_ERR_PERM:
		return "ISO_ERR_PERM";
	case ISO_ERR_RANGE:
		return "ISO_ERR_RANGE";
	case ISO_ERR_UNSUPPORTED:
		return "ISO_ERR_UNSUPPORTED";
	case ISO_ERR_TOOBIG:
		return "ISO_ERR_TOOBIG";
	case ISO_ERR_BUSY:
		return "ISO_ERR_BUSY";
	case ISO_ERR_INTERNAL:
		return "ISO_ERR_INTERNAL";
	case ISO_ERR_PROTO:
		return "ISO_ERR_PROTO";
	case ISO_ERR_NOTLEADER:
		return "ISO_ERR_NOTLEADER";
	case ISO_ERR_PRECONDITION:
		return "ISO_ERR_PRECONDITION";
	case ISO_ERR_LIMIT:
		return "ISO_ERR_LIMIT";
	case ISO_ERR_EXPIRED:
		return "ISO_ERR_EXPIRED";
	case ISO_ERR_STALE_WRITE:
		return "ISO_ERR_STALE_WRITE";
	}
	return "ISO_ERR_UNKNOWN";
}

iso_err iso_err_from_errno(int e)
{
	switch (e) {
	case 0:
		return ISO_OK;
	case ENOMEM:
		return ISO_ERR_NOMEM;
	case EINVAL:
		return ISO_ERR_INVAL;
	case ENOENT:
		return ISO_ERR_NOTFOUND;
	case EEXIST:
		return ISO_ERR_EXISTS;
	case ENOSPC:
	case EDQUOT:
		return ISO_ERR_FULL;
	case EAGAIN:
#if EWOULDBLOCK != EAGAIN
	case EWOULDBLOCK:
#endif
	case EINTR:
		return ISO_ERR_AGAIN;
	case ETIMEDOUT:
		return ISO_ERR_TIMEOUT;
	case EPIPE:
	case ECONNRESET:
	case ESHUTDOWN:
		return ISO_ERR_CLOSED;
	case EACCES:
	case EPERM:
		return ISO_ERR_PERM;
	case ERANGE:
	case EOVERFLOW:
		return ISO_ERR_RANGE;
	case ENOSYS:
	case ENOTSUP:
		return ISO_ERR_UNSUPPORTED;
	case EFBIG:
	case EMSGSIZE:
		return ISO_ERR_TOOBIG;
	case EBUSY:
		return ISO_ERR_BUSY;
	default:
		return ISO_ERR_IO;
	}
}

/* ------------------------------------------------------------------ allocation */

static ISO_NORETURN void oom(size_t n)
{
	/* Deliberately not going through the log formatter: it allocates. */
	fprintf(stderr, "fatal: out of memory allocating %zu bytes\n", n);
	abort();
}

void *iso_xmalloc(size_t n)
{
	void *p = malloc(n ? n : 1);
	if (ISO_UNLIKELY(!p))
		oom(n);
	return p;
}

void *iso_xcalloc(size_t n, size_t size)
{
	void *p = calloc(n ? n : 1, size ? size : 1);
	if (ISO_UNLIKELY(!p))
		oom(n * size);
	return p;
}

void *iso_xrealloc(void *p, size_t n)
{
	void *q = realloc(p, n ? n : 1);
	if (ISO_UNLIKELY(!q))
		oom(n);
	return q;
}

char *iso_xstrdup(const char *s)
{
	size_t n = strlen(s) + 1;
	char *p = iso_xmalloc(n);
	memcpy(p, s, n);
	return p;
}

void *iso_xmemdup(const void *p, size_t n)
{
	void *q = iso_xmalloc(n);
	if (n)
		memcpy(q, p, n);
	return q;
}

void *iso_aligned_alloc(size_t align, size_t n)
{
	void *p = NULL;
	/* posix_memalign requires a multiple of sizeof(void *) and a power of two. */
	if (align < sizeof(void *))
		align = sizeof(void *);
	int rc = posix_memalign(&p, align, n ? n : align);
	if (ISO_UNLIKELY(rc != 0))
		oom(n);
	return p;
}

void iso_aligned_free(void *p)
{
	free(p);
}

/* ------------------------------------------------------------------ strings */

size_t iso_strlcpy(char *dst, const char *src, size_t dstsize)
{
	size_t srclen = strlen(src);
	if (dstsize) {
		size_t copy = srclen < dstsize - 1 ? srclen : dstsize - 1;
		memcpy(dst, src, copy);
		dst[copy] = '\0';
	}
	return srclen;
}

size_t iso_strlcat(char *dst, const char *src, size_t dstsize)
{
	size_t dlen = strnlen(dst, dstsize);
	if (dlen == dstsize)
		return dstsize + strlen(src);
	return dlen + iso_strlcpy(dst + dlen, src, dstsize - dlen);
}

void iso_str_sanitize(char *s, size_t size)
{
	if (size == 0)
		return;

	size_t i = 0;
	for (; i < size && s[i] != '\0'; i++) {
		unsigned char c = (unsigned char)s[i];
		if (c < 0x20 || c > 0x7E)
			s[i] = '?';
	}

	/* Everything from the terminator on is zeroed rather than left as it was: a field that
	 * has been copied into a fixed-size record travels, and trailing bytes after the NUL are
	 * bytes of somebody's memory going somewhere they were never meant to. */
	for (; i < size; i++)
		s[i] = '\0';

	s[size - 1] = '\0';
}

char *iso_strtrim(char *s)
{
	while (*s && isspace((unsigned char)*s))
		s++;
	char *end = s + strlen(s);
	while (end > s && isspace((unsigned char)end[-1]))
		end--;
	*end = '\0';
	return s;
}

bool iso_str_eq_ci(const char *a, const char *b)
{
	while (*a && *b) {
		if (tolower((unsigned char)*a) != tolower((unsigned char)*b))
			return false;
		a++;
		b++;
	}
	return *a == *b;
}

bool iso_str_starts_with(const char *s, const char *prefix)
{
	size_t n = strlen(prefix);
	return strncmp(s, prefix, n) == 0;
}

bool iso_str_ends_with(const char *s, const char *suffix)
{
	size_t sl = strlen(s), fl = strlen(suffix);
	return fl <= sl && memcmp(s + sl - fl, suffix, fl) == 0;
}

bool iso_parse_u64(const char *s, int base, uint64_t *out)
{
	if (!s || !*s)
		return false;
	/* strtoull happily accepts "-1" and wraps; reject a sign outright. */
	const char *p = s;
	while (*p && isspace((unsigned char)*p))
		p++;
	if (*p == '-' || *p == '+')
		return false;

	errno = 0;
	char *end = NULL;
	unsigned long long v = strtoull(p, &end, base);
	if (errno == ERANGE || end == p)
		return false;
	while (*end && isspace((unsigned char)*end))
		end++;
	if (*end)
		return false;
	*out = (uint64_t)v;
	return true;
}

bool iso_parse_i64(const char *s, int base, int64_t *out)
{
	if (!s || !*s)
		return false;
	errno = 0;
	char *end = NULL;
	long long v = strtoll(s, &end, base);
	if (errno == ERANGE || end == s)
		return false;
	while (*end && isspace((unsigned char)*end))
		end++;
	if (*end)
		return false;
	*out = (int64_t)v;
	return true;
}

bool iso_parse_bool(const char *s, bool *out)
{
	if (!s)
		return false;
	static const char *yes[] = { "1", "true", "yes", "on", "enable", "enabled" };
	static const char *no[] = { "0", "false", "no", "off", "disable", "disabled" };
	for (size_t i = 0; i < ISO_ARRAY_LEN(yes); i++) {
		if (iso_str_eq_ci(s, yes[i])) {
			*out = true;
			return true;
		}
	}
	for (size_t i = 0; i < ISO_ARRAY_LEN(no); i++) {
		if (iso_str_eq_ci(s, no[i])) {
			*out = false;
			return true;
		}
	}
	return false;
}

/* Multiply with overflow detection so "999999999999T" is rejected rather than wrapped. */
static bool mul_ov(uint64_t a, uint64_t b, uint64_t *out)
{
	return !__builtin_mul_overflow(a, b, out);
}

bool iso_parse_size(const char *s, uint64_t *out)
{
	if (!s || !*s)
		return false;
	const char *p = s;
	while (*p && isspace((unsigned char)*p))
		p++;
	if (!isdigit((unsigned char)*p))
		return false;

	errno = 0;
	char *end = NULL;
	unsigned long long v = strtoull(p, &end, 10);
	if (errno == ERANGE || end == p)
		return false;

	while (*end && isspace((unsigned char)*end))
		end++;

	uint64_t mult = 1;
	switch (*end) {
	case '\0':
		break;
	case 'k':
	case 'K':
		mult = ISO_KIB;
		end++;
		break;
	case 'm':
	case 'M':
		mult = ISO_MIB;
		end++;
		break;
	case 'g':
	case 'G':
		mult = ISO_GIB;
		end++;
		break;
	case 't':
	case 'T':
		mult = ISO_TIB;
		end++;
		break;
	case 'b':
	case 'B':
		end++;
		break;
	default:
		return false;
	}
	/* Tolerate the "iB"/"B" tails of 4KiB, 4Kb, 4K. */
	if (*end == 'i' || *end == 'I')
		end++;
	if (*end == 'b' || *end == 'B')
		end++;
	while (*end && isspace((unsigned char)*end))
		end++;
	if (*end)
		return false;

	return mul_ov((uint64_t)v, mult, out);
}

bool iso_parse_duration_ns(const char *s, uint64_t *out)
{
	if (!s || !*s)
		return false;
	const char *p = s;
	while (*p && isspace((unsigned char)*p))
		p++;
	if (!isdigit((unsigned char)*p))
		return false;

	errno = 0;
	char *end = NULL;
	unsigned long long v = strtoull(p, &end, 10);
	if (errno == ERANGE || end == p)
		return false;

	while (*end && isspace((unsigned char)*end))
		end++;

	static const struct {
		const char *suffix;
		uint64_t ns;
	} units[] = {
		{ "ns", 1ULL },
		{ "us", 1000ULL },
		{ "ms", 1000ULL * 1000 },
		{ "s", 1000ULL * 1000 * 1000 },
		{ "m", 60ULL * 1000 * 1000 * 1000 },
		{ "h", 3600ULL * 1000 * 1000 * 1000 },
		{ "d", 86400ULL * 1000 * 1000 * 1000 },
	};

	if (!*end) /* bare number: seconds, matching the *_s config keys */
		return mul_ov((uint64_t)v, 1000ULL * 1000 * 1000, out);

	for (size_t i = 0; i < ISO_ARRAY_LEN(units); i++) {
		size_t n = strlen(units[i].suffix);
		if (strncmp(end, units[i].suffix, n) == 0) {
			const char *rest = end + n;
			while (*rest && isspace((unsigned char)*rest))
				rest++;
			if (*rest)
				continue;
			return mul_ov((uint64_t)v, units[i].ns, out);
		}
	}
	return false;
}

char *iso_fmt_bytes(char *buf, size_t bufsize, uint64_t bytes)
{
	static const char *unit[] = { "B", "KiB", "MiB", "GiB", "TiB", "PiB", "EiB" };
	unsigned u = 0;
	double v = (double)bytes;
	while (v >= 1024.0 && u + 1 < ISO_ARRAY_LEN(unit)) {
		v /= 1024.0;
		u++;
	}
	if (u == 0)
		snprintf(buf, bufsize, "%llu B", (unsigned long long)bytes);
	else
		snprintf(buf, bufsize, "%.1f %s", v, unit[u]);
	return buf;
}

char *iso_fmt_size(char *buf, size_t bufsize, uint64_t bytes)
{
	static const struct {
		uint64_t unit;
		char suffix;
	} step[] = { { ISO_TIB, 'T' }, { ISO_GIB, 'G' }, { ISO_MIB, 'M' }, { ISO_KIB, 'K' } };

	for (unsigned i = 0; i < ISO_ARRAY_LEN(step); i++) {
		if (bytes >= step[i].unit && bytes % step[i].unit == 0) {
			snprintf(buf, bufsize, "%llu%c",
				 (unsigned long long)(bytes / step[i].unit), step[i].suffix);
			return buf;
		}
	}
	snprintf(buf, bufsize, "%llu", (unsigned long long)bytes);
	return buf;
}

char *iso_fmt_threshold(char *buf, size_t bufsize, uint64_t bytes)
{
	if (bytes < ISO_KIB || bytes % ISO_KIB == 0)
		return iso_fmt_size(buf, bufsize, bytes);
	snprintf(buf, bufsize, "%.1fK", (double)bytes / (double)ISO_KIB);
	return buf;
}

/* ------------------------------------------------------------------ misc */

bool iso_ct_eq(const void *a, const void *b, size_t n)
{
	const unsigned char *x = a, *y = b;
	unsigned char diff = 0;
	for (size_t i = 0; i < n; i++)
		diff |= (unsigned char)(x[i] ^ y[i]);
	return diff == 0;
}

void iso_memzero(void *p, size_t n)
{
	memset(p, 0, n);
	__asm__ __volatile__("" : : "r"(p) : "memory");
}

#ifdef ISO_DEBUG
ssize_t (*iso_getrandom_hook)(void *buf, size_t n, unsigned flags);
#endif

void iso_random_bytes(void *buf, size_t n)
{
	unsigned char *p = buf;
	size_t got = 0;
	while (got < n) {
		ssize_t r;
#ifdef ISO_DEBUG
		if (iso_getrandom_hook)
			r = iso_getrandom_hook(p + got, n - got, 0);
		else
#endif
			r = getrandom(p + got, n - got, 0);
		if (r < 0) {
			if (errno == EINTR)
				continue;
			fprintf(stderr, "fatal: getrandom failed: %s\n", strerror(errno));
			abort();
		}
		got += (size_t)r;
	}
}

bool iso_mem_eq_const(const void *a, const void *b, size_t n)
{
	const volatile uint8_t *x = a;
	const volatile uint8_t *y = b;
	uint8_t diff = 0;

	/* No early exit, and the accumulator is volatile so the compiler cannot introduce one. */
	for (size_t i = 0; i < n; i++)
		diff |= (uint8_t)(x[i] ^ y[i]);

	return diff == 0;
}

/* ------------------------------------------------------------------ whole writes */

#ifdef ISO_DEBUG
ssize_t (*iso_pwrite_hook)(int fd, const void *buf, size_t len, uint64_t off);
#endif

int iso_pwrite_full(int fd, const void *buf, size_t len, uint64_t off)
{
	const uint8_t *p = buf;
	size_t done = 0;

	while (done < len) {
		ssize_t n;
#ifdef ISO_DEBUG
		if (iso_pwrite_hook)
			n = iso_pwrite_hook(fd, p + done, len - done, off + done);
		else
#endif
			n = pwrite(fd, p + done, len - done, (off_t)(off + done));

		if (n < 0) {
			if (errno == EINTR)
				continue;
			return errno;
		}
		if (n == 0)
			return EIO;
		done += (size_t)n;
	}
	return 0;
}

iso_err iso_fd_limit_raise(uint64_t *was, uint64_t *soft, uint64_t *hard)
{
	struct rlimit rl;
	if (getrlimit(RLIMIT_NOFILE, &rl) != 0) {
		*was = *soft = *hard = 0;
		return iso_err_from_errno(errno);
	}
	*was = *soft = (uint64_t)rl.rlim_cur;
	*hard = (uint64_t)rl.rlim_max;
	if ((uint64_t)rl.rlim_cur >= *hard)
		return ISO_OK;
	struct rlimit up = { .rlim_cur = rl.rlim_max, .rlim_max = rl.rlim_max };
	if (setrlimit(RLIMIT_NOFILE, &up) != 0)
		return iso_err_from_errno(errno);
	*soft = *hard;
	return ISO_OK;
}

uint64_t iso_fds_open(void)
{
	struct stat st;
	if (stat("/proc/self/fd", &st) == 0 && st.st_size > 0)
		return (uint64_t)st.st_size;
	DIR *d = opendir("/proc/self/fd");
	if (!d) {
		struct rlimit rl;
		if (errno == EMFILE && getrlimit(RLIMIT_NOFILE, &rl) == 0)
			return (uint64_t)rl.rlim_cur;
		return 0;
	}
	uint64_t n = 0;
	struct dirent *e;
	while ((e = readdir(d)) != NULL)
		n += e->d_name[0] != '.';
	closedir(d);
	return n ? n - 1 : 0; /* less the walk's own */
}

int iso_fd_reopen(int fd, int flags)
{
	if (fd < 0) {
		errno = EBADF;
		return -1;
	}
	char path[64];
	snprintf(path, sizeof path, "/proc/self/fd/%d", fd);
	return open(path, flags | O_CLOEXEC);
}

const char *iso_fd_reopen_remedy(int e)
{
	if (e == EMFILE || e == ENFILE)
		return "; the process is at its descriptor limit: raise the hard limit (LimitNOFILE= in "
		       "the service's unit, `ulimit -Hn` where it is started)";
	if (e == ENOENT)
		return "; the descriptor is reopened through /proc/self/fd, so /proc must be mounted "
		       "where the node runs (`mount -t proc proc /proc`)";
	return "";
}

#ifdef ISO_DEBUG
int (*iso_fsync_dir_hook)(const char *dir);
#endif

int iso_fsync_dir(const char *dir)
{
	int e = 0;
#ifdef ISO_DEBUG
	if (iso_fsync_dir_hook)
		e = iso_fsync_dir_hook(dir);
#endif
	if (!e) {
		int fd = open(dir, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
		if (fd < 0)
			return errno ? errno : EIO;
		e = fsync(fd) == 0 ? 0 : (errno ? errno : EIO);
		close(fd);
	}
	/* A filesystem with no directory sync to give says EINVAL (some FUSE and network ones): it
	 * has nothing more to make durable, and a node that started on one before #129 still does.
	 * PostgreSQL's fsync_fname takes it so too. */
	return e == EINVAL ? 0 : e;
}

int iso_fsync_datadir(const char *datadir, char *warn, size_t warnsize)
{
	if (warnsize)
		warn[0] = '\0';
	int e = iso_fsync_parent(datadir);
	if (e != EACCES)
		return e;
	snprintf(warn, warnsize,
		 "%s: the directory that holds it cannot be opened to be synced (%s), so a power cut "
		 "in the next seconds can take the datadir back with what is written in it; give "
		 "this user read access to that directory",
		 datadir, strerror(e));
	return 0;
}

int iso_fsync_parent(const char *path)
{
	char dir[4096];
	size_t n = iso_strlcpy(dir, path, sizeof dir);
	if (n >= sizeof dir)
		return ENAMETOOLONG;
	while (n > 1 && dir[n - 1] == '/')
		dir[--n] = '\0';
	char *slash = strrchr(dir, '/');
	if (!slash)
		return iso_fsync_dir(".");
	if (slash == dir)
		slash[1] = '\0'; /* the root */
	else
		*slash = '\0';
	return iso_fsync_dir(dir);
}

/* ------------------------------------------------------------------ operator-named outputs
 *
 * A path an operator names as an output -- a configuration to write, a chunk to fetch into, a
 * report, a certificate -- is written only when it is absent or a regular file (#542, #544,
 * plan 28f). isod usually runs as root, and as root a mistaken `/dev/sdb` is a disk: an open with
 * O_TRUNC writes over its first bytes, and a rename over it unlinks the node and leaves a file in
 * its place. A FIFO with no reader hangs the tool, and a symlink would be written through to
 * whatever it points at. Every refusal says what the path is and what to name instead.
 *
 * NOTE: lstat comes first in every routine so that a device is refused without being opened at
 * all -- opening some devices has effects of its own (a tape rewinds, a terminal becomes the
 * controlling one). The checks after the open only catch a name swapped in between.
 */

/*
 * iso_file_kind
 *		What a stat mode is, in words for a message: "a block device", "a FIFO", ...
 *
 * The result is a static string.
 */
const char *iso_file_kind(unsigned mode)
{
	switch (mode & S_IFMT) {
	case S_IFREG:
		return "a regular file";
	case S_IFDIR:
		return "a directory";
	case S_IFBLK:
		return "a block device";
	case S_IFCHR:
		return "a character device";
	case S_IFIFO:
		return "a FIFO";
	case S_IFSOCK:
		return "a socket";
	case S_IFLNK:
		return "a symbolic link";
	default:
		return "a special file";
	}
}

/* The refusal of `path`, which is not a regular file, in `err`; always -1. A device is never told
 * to be removed: the remedy is to name a file, since the node is almost certainly not the mistake. */
static int refuse_kind(const char *path, unsigned mode, char *err, size_t errsize)
{
	if (S_ISLNK(mode))
		iso_errf(err, errsize, ISO_ERR_INVAL,
			 "%s is a symbolic link; refusing to write through it. Name the file it points "
			 "to instead",
			 path);
	else
		iso_errf(err, errsize, ISO_ERR_INVAL,
			 "%s is %s, not a regular file; refusing to write over it. Name a regular "
			 "file instead",
			 path, iso_file_kind(mode));
	errno = EEXIST;
	return -1;
}

static int refuse_errno(const char *path, int e, char *err, size_t errsize)
{
	iso_errf(err, errsize, ISO_ERR_IO, "%s: %s", path, strerror(e));
	errno = e;
	return -1;
}

/*
 * iso_path_replaceable
 *		Whether `path` may be created or replaced: absent, or a regular file.
 *
 * lstat only, so a symlink is judged as itself, never as its target. Returns 0 when it may;
 * -1 with the reason in `err` when it is anything else, or when lstat fails other than with
 * ENOENT (a directory on the way that cannot be searched, say). Touches nothing.
 */
int iso_path_replaceable(const char *path, char *err, size_t errsize)
{
	struct stat st;
	if (lstat(path, &st) != 0)
		return errno == ENOENT ? 0 : refuse_errno(path, errno, err, errsize);
	return S_ISREG(st.st_mode) ? 0 : refuse_kind(path, st.st_mode, err, errsize);
}

/*
 * iso_open_replaceable
 *		Open an operator-named output for writing from its start, refusing anything but a file.
 *
 * Returns a descriptor (O_WRONLY, O_CLOEXEC) on a regular file that is empty -- created with
 * `mode` if it was absent, truncated if it held something -- or -1 with `err` filled, having
 * written nothing. The caller owns and closes the descriptor; nothing is synced.
 *
 * O_TRUNC is deliberately not used: it acts at the open, before anything could look at what was
 * opened. The open is O_NOFOLLOW (a symlink swapped in after the lstat fails with ELOOP) and
 * O_NONBLOCK (a FIFO swapped in fails with ENXIO rather than hanging until a reader comes); fstat
 * then confirms a regular file before ftruncate, and O_NONBLOCK is cleared again.
 */
int iso_open_replaceable(const char *path, unsigned mode, char *err, size_t errsize)
{
	if (iso_path_replaceable(path, err, errsize) != 0)
		return -1;
	int fd = open(path, O_WRONLY | O_CREAT | O_NOFOLLOW | O_NONBLOCK | O_CLOEXEC, (mode_t)mode);
	if (fd < 0)
		return errno == ELOOP ? refuse_kind(path, S_IFLNK, err, errsize)
				      : refuse_errno(path, errno, err, errsize);
	struct stat st;
	if (fstat(fd, &st) != 0) {
		int e = errno;
		close(fd);
		return refuse_errno(path, e, err, errsize);
	}
	if (!S_ISREG(st.st_mode)) {
		close(fd);
		return refuse_kind(path, st.st_mode, err, errsize);
	}
	int fl = fcntl(fd, F_GETFL);
	if (ftruncate(fd, 0) != 0 || fl < 0 || fcntl(fd, F_SETFL, fl & ~O_NONBLOCK) != 0) {
		int e = errno;
		close(fd);
		return refuse_errno(path, e, err, errsize);
	}
	return fd;
}

/*
 * iso_create_new
 *		Create `path` afresh for writing: a temporary name a later rename moves into place.
 *
 * O_CREAT|O_EXCL, which never follows a symlink and never opens an existing node. A name that is
 * already there is taken to be a stale temporary from an interrupted run and unlinked -- but only
 * when lstat says it is a regular file; anything else is refused by kind. Returns the descriptor
 * (O_WRONLY, O_CLOEXEC; the caller owns it) or -1 with `err` filled.
 */
int iso_create_new(const char *path, unsigned mode, char *err, size_t errsize)
{
	for (int tries = 0;; tries++) {
		int fd = open(path, O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, (mode_t)mode);
		if (fd >= 0)
			return fd;
		if (errno != EEXIST || tries > 0)
			return refuse_errno(path, errno, err, errsize);
		struct stat st;
		if (lstat(path, &st) == 0) {
			if (!S_ISREG(st.st_mode))
				return refuse_kind(path, st.st_mode, err, errsize);
			if (unlink(path) != 0 && errno != ENOENT)
				return refuse_errno(path, errno, err, errsize);
		} else if (errno != ENOENT) {
			return refuse_errno(path, errno, err, errsize);
		}
	}
}

/*
 * iso_rename_replaceable
 *		Rename `from` over `to` when `to` is absent or a regular file.
 *
 * The gate is taken again here, at the rename, whatever the caller checked before writing `from`.
 * When `to` was absent the rename is renameat2(RENAME_NOREPLACE), so a node that appears in between
 * is never replaced (a filesystem without the flag falls back to rename). Returns 0, or -1 with
 * `err` filled and `from` left where it was for the caller to remove. Nothing is synced: the
 * caller syncs the directory (iso_fsync_parent) for the rename to be durable.
 *
 * XXX: a regular file swapped for a device between the lstat and a replacing rename is not
 * caught; no rename can be made conditional on the type of what it replaces. That takes a second
 * actor with root on the host, not a mistake (plan 28f).
 */
int iso_rename_replaceable(const char *from, const char *to, char *err, size_t errsize)
{
	struct stat st;
	if (lstat(to, &st) == 0) {
		if (!S_ISREG(st.st_mode))
			return refuse_kind(to, st.st_mode, err, errsize);
		if (rename(from, to) == 0)
			return 0;
	} else if (errno != ENOENT) {
		return refuse_errno(to, errno, err, errsize);
	} else if (renameat2(AT_FDCWD, from, AT_FDCWD, to, RENAME_NOREPLACE) == 0) {
		return 0;
	} else if (errno == EEXIST) {
		iso_errf(err, errsize, ISO_ERR_INVAL,
			 "%s appeared while it was being written; look at what it is, then run again",
			 to);
		return -1;
	} else if ((errno == EINVAL || errno == ENOSYS) && rename(from, to) == 0) {
		return 0;
	}
	return refuse_errno(to, errno, err, errsize);
}

bool iso_accept_short(int err)
{
	return err == EMFILE || err == ENFILE || err == ENOBUFS || err == ENOMEM;
}

void iso_accept_short_remedy(int err, char *out, size_t n)
{
	if (err == EMFILE) {
		struct rlimit rl = { 0, 0 };
		(void)getrlimit(RLIMIT_NOFILE, &rl);
		snprintf(out, n,
			 "this process holds %llu descriptors, its limit (RLIMIT_NOFILE %llu, hard %llu): "
			 "raise the hard limit -- LimitNOFILE= in the service's unit, `ulimit -Hn` where "
			 "it is started -- or find what holds them in /proc/%d/fd",
			 (unsigned long long)iso_fds_open(), (unsigned long long)rl.rlim_cur,
			 (unsigned long long)rl.rlim_max, (int)getpid());
	} else if (err == ENFILE) {
		snprintf(out, n, "the system holds every descriptor it may (fs.file-max): raise it, "
				 "or find the process that holds them");
	} else {
		snprintf(out, n, "the system is short of memory for a socket: see what holds it "
				 "(/proc/meminfo, the kernel log)");
	}
}
