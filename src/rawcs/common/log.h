/* SPDX-License-Identifier: AGPL-3.0-only */
/* Structured-enough logging: one line per record, written with a single write(2) so lines from
 * different worker threads never interleave. */
#ifndef ISO_COMMON_LOG_H
#define ISO_COMMON_LOG_H

#include <stdarg.h>
#include <stdbool.h>

#include "common/util.h"

typedef enum {
	ISO_LOG_ERR = 0,
	ISO_LOG_WARN = 1,
	ISO_LOG_INFO = 2,
	ISO_LOG_DEBUG = 3,
	ISO_LOG_TRACE = 4,
} iso_log_level;

/* Write to `fd` (typically STDERR_FILENO) at `level` and below. Safe to call more than once.
 * `color` follows the terminal when set to -1, is forced on with 1 and off with 0. */
void iso_log_init(int fd, iso_log_level level, int color);

void iso_log_set_level(iso_log_level level);
iso_log_level iso_log_get_level(void);
/* The descriptor lines are written to: what a caller that points the log somewhere for a while
 * puts back afterwards, rather than assuming it was stderr. */
int iso_log_get_fd(void);

/* Parse "err"/"warn"/"info"/"debug"/"trace". Returns false if unrecognised. */
bool iso_log_parse_level(const char *s, iso_log_level *out);
const char *iso_log_level_name(iso_log_level level);

/* Tag the calling thread; the tag appears in every line it logs (e.g. "worker3", "scrub:sdb"). */
void iso_log_set_thread_name(const char *name);

void iso_log_write(iso_log_level level, const char *file, int line, const char *fmt, ...)
	ISO_PRINTF(4, 5);
void iso_log_vwrite(iso_log_level level, const char *file, int line, const char *fmt, va_list ap);

/* Emit a hex + ASCII dump at TRACE level; for protocol debugging only. */
void iso_log_hexdump(iso_log_level level, const char *what, const void *buf, size_t n);

/* The level check is inlined so a disabled TRACE call costs a predictable load and branch. The
 * load is atomic and relaxed, because a level set while other threads log is otherwise a data race
 * (plan 17i-0); on x86 it is the plain load it always was. Only through ISO_LOG_LEVEL_NOW. */
extern iso_log_level iso_log_level_current;
#define ISO_LOG_LEVEL_NOW() ((iso_log_level)__atomic_load_n(&iso_log_level_current, __ATOMIC_RELAXED))

#define ISO_LOG_AT(lvl, ...)                                                   \
	do {                                                                   \
		if ((int)(lvl) <= (int)ISO_LOG_LEVEL_NOW())                    \
			iso_log_write((lvl), __FILE__, __LINE__, __VA_ARGS__); \
	} while (0)

#define LOG_ERR(...) ISO_LOG_AT(ISO_LOG_ERR, __VA_ARGS__)
#define LOG_WARN(...) ISO_LOG_AT(ISO_LOG_WARN, __VA_ARGS__)
#define LOG_INFO(...) ISO_LOG_AT(ISO_LOG_INFO, __VA_ARGS__)
#define LOG_DEBUG(...) ISO_LOG_AT(ISO_LOG_DEBUG, __VA_ARGS__)
#define LOG_TRACE(...) ISO_LOG_AT(ISO_LOG_TRACE, __VA_ARGS__)

/* Log at ERR and abort. Used for invariant violations that must not be caught in production. */
ISO_NORETURN void iso_panic(const char *file, int line, const char *fmt, ...) ISO_PRINTF(3, 4);

#define ISO_PANIC(...) iso_panic(__FILE__, __LINE__, __VA_ARGS__)

#define ISO_ASSERT(cond)                                                    \
	do {                                                                \
		if (ISO_UNLIKELY(!(cond)))                                  \
			ISO_PANIC("assertion failed: %s", #cond);           \
	} while (0)

/* Checked only in debug/tsan builds; use for hot-path invariants. */
#ifdef ISO_DEBUG
#define ISO_DASSERT(cond) ISO_ASSERT(cond)
#else
#define ISO_DASSERT(cond) ((void)0)
#endif

#endif /* ISO_COMMON_LOG_H */
