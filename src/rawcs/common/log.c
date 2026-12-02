/* SPDX-License-Identifier: AGPL-3.0-only */
#include "common/log.h"

#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

#include "common/clock.h"

/* Read and written only atomically, all three (plan 17i-0): the node's threads log while a level
 * can be changed, and every test that reads what a daemon said points the log at a file and back
 * while that daemon's metadata worker and flush threads are writing lines -- a race
 * ThreadSanitizer reported in the `mds_*` suite. The level and the colour flag order nothing and
 * are relaxed; the descriptor is released and acquired (see iso_log_init). On x86 each load is the
 * plain load it was. Relaxed and not `_Atomic`'s sequential consistency for the reason `cs_io`'s
 * counters are: under ThreadSanitizer a seq_cst access synchronises on the variable, and the level
 * is read by every LOG_ call on every thread. */
iso_log_level iso_log_level_current = ISO_LOG_WARN;

static int log_fd = 2;
static bool log_color;
static _Thread_local char thread_name[16];

/* A whole record is formatted into a stack buffer and written once, so concurrent workers never
 * produce interleaved lines and the logger never allocates. */
#define LOG_LINE_MAX 2048

static const char *const level_name[] = { "ERR", "WARN", "INFO", "DEBUG", "TRACE" };
static const char *const level_color[] = {
	"\033[1;31m", /* err   */
	"\033[1;33m", /* warn  */
	"\033[0;32m", /* info  */
	"\033[0;36m", /* debug */
	"\033[0;90m", /* trace */
};

void iso_log_init(int fd, iso_log_level level, int color)
{
	/* Release, and acquire where a line is written: whoever opened `fd` did so before this,
	 * and a writer on another thread must see the descriptor as opened, not only its number
	 * (ThreadSanitizer tracks descriptors, and relaxed was a race between a test's `open` and a
	 * worker's `write`). Read once a line, not once a check, so it costs nothing that counts. */
	__atomic_store_n(&log_fd, fd, __ATOMIC_RELEASE);
	__atomic_store_n(&iso_log_level_current, level, __ATOMIC_RELAXED);
	__atomic_store_n(&log_color, color < 0 ? isatty(fd) == 1 : color != 0, __ATOMIC_RELAXED);
}

void iso_log_set_level(iso_log_level level)
{
	__atomic_store_n(&iso_log_level_current, level, __ATOMIC_RELAXED);
}

iso_log_level iso_log_get_level(void)
{
	return ISO_LOG_LEVEL_NOW();
}

int iso_log_get_fd(void)
{
	return __atomic_load_n(&log_fd, __ATOMIC_ACQUIRE);
}

const char *iso_log_level_name(iso_log_level level)
{
	return (unsigned)level < ISO_ARRAY_LEN(level_name) ? level_name[level] : "?";
}

bool iso_log_parse_level(const char *s, iso_log_level *out)
{
	static const struct {
		const char *name;
		iso_log_level level;
	} tab[] = {
		{ "err", ISO_LOG_ERR },     { "error", ISO_LOG_ERR },
		{ "warn", ISO_LOG_WARN },   { "warning", ISO_LOG_WARN },
		{ "info", ISO_LOG_INFO },   { "debug", ISO_LOG_DEBUG },
		{ "trace", ISO_LOG_TRACE },
	};
	for (size_t i = 0; i < ISO_ARRAY_LEN(tab); i++) {
		if (iso_str_eq_ci(s, tab[i].name)) {
			*out = tab[i].level;
			return true;
		}
	}
	return false;
}

void iso_log_set_thread_name(const char *name)
{
	iso_strlcpy(thread_name, name, sizeof thread_name);
}

/* Trim the leading "src/" and directory noise so lines stay short: "src/net/ev.c" -> "net/ev.c". */
static const char *short_file(const char *file)
{
	const char *p = strstr(file, "src/");
	if (p)
		return p + 4;
	p = strrchr(file, '/');
	return p ? p + 1 : file;
}

void iso_log_vwrite(iso_log_level level, const char *file, int line, const char *fmt, va_list ap)
{
	char buf[LOG_LINE_MAX];
	int n = 0;

	uint64_t wall = iso_realtime_ns();
	time_t secs = (time_t)(wall / 1000000000ULL);
	unsigned msec = (unsigned)(wall % 1000000000ULL / 1000000ULL);
	struct tm tm;
	gmtime_r(&secs, &tm);

	bool colored = __atomic_load_n(&log_color, __ATOMIC_RELAXED);
	const char *color = colored ? level_color[level] : "";
	const char *reset = colored ? "\033[0m" : "";

	n += snprintf(buf + n, sizeof buf - (size_t)n,
		      "%04d-%02d-%02dT%02d:%02d:%02d.%03uZ %s%-5s%s ", tm.tm_year + 1900,
		      tm.tm_mon + 1, tm.tm_mday, tm.tm_hour, tm.tm_min, tm.tm_sec, msec, color,
		      iso_log_level_name(level), reset);

	if (n < (int)sizeof buf && thread_name[0])
		n += snprintf(buf + n, sizeof buf - (size_t)n, "[%s] ", thread_name);

	if (n < (int)sizeof buf && level >= ISO_LOG_DEBUG)
		n += snprintf(buf + n, sizeof buf - (size_t)n, "%s:%d ", short_file(file), line);

	if (n < (int)sizeof buf)
		n += vsnprintf(buf + n, sizeof buf - (size_t)n, fmt, ap);

	/* snprintf returns what it *would* have written; clamp before appending the newline. */
	size_t len = n < 0 ? 0 : (size_t)n;
	if (len > sizeof buf - 2)
		len = sizeof buf - 2;
	buf[len++] = '\n';

	/* A short write on a log fd is not worth a retry loop; losing a partial line is better than
	 * blocking a worker. EINTR is the one case worth retrying. */
	int fd = __atomic_load_n(&log_fd, __ATOMIC_ACQUIRE);
	ssize_t rc;
	do {
		rc = write(fd, buf, len);
	} while (rc < 0 && errno == EINTR);
	(void)rc;
}

void iso_log_write(iso_log_level level, const char *file, int line, const char *fmt, ...)
{
	va_list ap;
	va_start(ap, fmt);
	iso_log_vwrite(level, file, line, fmt, ap);
	va_end(ap);
}

void iso_log_hexdump(iso_log_level level, const char *what, const void *buf, size_t n)
{
	if (level > ISO_LOG_LEVEL_NOW())
		return;

	const unsigned char *p = buf;
	iso_log_write(level, __FILE__, __LINE__, "%s (%zu bytes)", what, n);
	for (size_t off = 0; off < n; off += 16) {
		char line[128];
		int k = snprintf(line, sizeof line, "  %04zx  ", off);
		for (size_t i = 0; i < 16; i++) {
			if (off + i < n)
				k += snprintf(line + k, sizeof line - (size_t)k, "%02x ",
					      p[off + i]);
			else
				k += snprintf(line + k, sizeof line - (size_t)k, "   ");
			if (i == 7)
				k += snprintf(line + k, sizeof line - (size_t)k, " ");
		}
		k += snprintf(line + k, sizeof line - (size_t)k, " |");
		for (size_t i = 0; i < 16 && off + i < n; i++) {
			unsigned char c = p[off + i];
			k += snprintf(line + k, sizeof line - (size_t)k, "%c",
				      c >= 32 && c < 127 ? c : '.');
		}
		snprintf(line + k, sizeof line - (size_t)k, "|");
		iso_log_write(level, __FILE__, __LINE__, "%s", line);
	}
}

void iso_panic(const char *file, int line, const char *fmt, ...)
{
	va_list ap;
	va_start(ap, fmt);
	iso_log_vwrite(ISO_LOG_ERR, file, line, fmt, ap);
	va_end(ap);
	abort();
}
