/* SPDX-License-Identifier: AGPL-3.0-only */
/* Base types, attributes and small helpers shared by every module. */
#ifndef ISO_COMMON_UTIL_H
#define ISO_COMMON_UTIL_H

/* The build's version. Milestones are the unit of progress until 1.0 (plan section 16), so the
 * minor number says which milestone this is: 0.2 is M2. Every daemon and tool prints it, because
 * the first question about a cluster that is behaving strangely is which build is running. */
#define ISO_VERSION_MAJOR 0
#define ISO_VERSION_MINOR 2
#define ISO_VERSION_PATCH 0
#define ISO_VERSION_STRING "0.2.0"

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <string.h>
#include <sys/types.h> /* ssize_t, for the write hook below */

/* ------------------------------------------------------------------ attributes */

#define ISO_LIKELY(x)   __builtin_expect(!!(x), 1)
#define ISO_UNLIKELY(x) __builtin_expect(!!(x), 0)

#define ISO_UNUSED       __attribute__((unused))
#define ISO_NORETURN     __attribute__((noreturn))
#define ISO_NOINLINE     __attribute__((noinline))
#define ISO_PACKED       __attribute__((packed))
#define ISO_MUST_CHECK   __attribute__((warn_unused_result))
#define ISO_MALLOC_LIKE  __attribute__((malloc))
#define ISO_PRINTF(f, a) __attribute__((format(printf, f, a)))
#define ISO_ALIGNED(n)   __attribute__((aligned(n)))

/* ------------------------------------------------------------------ macros */

#define ISO_ARRAY_LEN(a) (sizeof(a) / sizeof((a)[0]))

#define ISO_MIN(a, b) ((a) < (b) ? (a) : (b))
#define ISO_MAX(a, b) ((a) > (b) ? (a) : (b))
#define ISO_CLAMP(v, lo, hi) ISO_MIN(ISO_MAX((v), (lo)), (hi))

/* Alignment helpers. `a` must be a power of two. */
#define ISO_ALIGN_UP(v, a)   (((v) + ((a) - 1)) & ~((a) - 1))
#define ISO_ALIGN_DOWN(v, a) ((v) & ~((a) - 1))
#define ISO_IS_ALIGNED(v, a) (((v) & ((a) - 1)) == 0)

/* Round-up division that does not overflow for values within half the type's range. */
#define ISO_DIV_UP(n, d) (((n) + (d) - 1) / (d))

#define ISO_KIB (1024ULL)
#define ISO_MIB (1024ULL * 1024ULL)
#define ISO_GIB (1024ULL * 1024ULL * 1024ULL)
#define ISO_TIB (1024ULL * 1024ULL * 1024ULL * 1024ULL)

/* Compile-time assertion usable at file scope. */
#define ISO_STATIC_ASSERT(cond, msg) _Static_assert(cond, msg)

/* ------------------------------------------------------------------ error codes
 *
 * Modules return negative `iso_err` values; 0 is success. Subsystems with richer failure modes
 * (isokv, chunkstore) define their own enums and map into these at the API boundary.
 */
typedef enum {
	ISO_OK = 0,
	ISO_ERR_NOMEM = -1,
	ISO_ERR_INVAL = -2,
	ISO_ERR_IO = -3,
	ISO_ERR_NOTFOUND = -4,
	ISO_ERR_EXISTS = -5,
	ISO_ERR_CORRUPT = -6,
	ISO_ERR_FULL = -7,
	ISO_ERR_AGAIN = -8,
	ISO_ERR_TIMEOUT = -9,
	ISO_ERR_CLOSED = -10,
	ISO_ERR_PERM = -11,
	ISO_ERR_RANGE = -12,
	ISO_ERR_UNSUPPORTED = -13,
	ISO_ERR_TOOBIG = -14,
	ISO_ERR_BUSY = -15,
	ISO_ERR_INTERNAL = -16,

	/* A peer sent something the protocol does not allow. Distinct from ISO_ERR_INVAL, which
	 * is this program's own mistake: one is a bug here, the other is a bug (or an attack)
	 * over there, and they need different responses. */
	ISO_ERR_PROTO = -17,

	/* This node is not the one that decides; the reply names who is (section 6). */
	ISO_ERR_NOTLEADER = -18,

	/* A conditional request asked for a state the store is not in: `If-None-Match: *` on a key
	 * that exists, or `If-Match` against a digest that is no longer current (#93). Its own code
	 * rather than ISO_ERR_EXISTS because a client is expected to see this one and retry its
	 * whole read-modify-write, and because a 412 that a caller loses in the same counter as an
	 * ordinary failure is a 412 nobody can act on. */
	ISO_ERR_PRECONDITION = -19,

	/* A count with a ceiling is at it: today the buckets the cluster map can hold (#148). Its
	 * own code rather than ISO_ERR_FULL, which is space -- devices, a queue -- that frees up by
	 * itself: a client told 507 waits for room that deleting objects never makes, where S3's
	 * answer is 400 TooManyBuckets, which says to stop. */
	ISO_ERR_LIMIT = -20,

	/* A request older than the service takes (#180): a PUT whose commit came more than the
	 * maximum PUT age after it began. Its own code because it is definite -- the write was
	 * refused, and what it wrote is garbage a gateway may queue at once -- where ISO_ERR_TIMEOUT
	 * says the transport cannot tell whether the far end acted. S3's 400 RequestTimeout. */
	ISO_ERR_EXPIRED = -21,

	/* A small PUT's commit that names an owner id the metadata group has fenced (plan 28-mf10,
	 * item 5): the id lies below the owner watermark, or in no block the group granted, so the
	 * chunks it names may already be an orphan sweep's. Definite: nothing was stored. The
	 * gateway, which holds the bytes until the commit answers, writes them again under ids
	 * that are not fenced and commits once more; a client that sees it is told 503 SlowDown. */
	ISO_ERR_STALE_WRITE = -22,
} iso_err;

/* Human-readable name for an `iso_err`, e.g. "ISO_ERR_IO". Never NULL. */
const char *iso_strerr(int err);

/* Fill in an operator-readable reason and return the code.
 *
 * Every function that can fail owes its caller a sentence and not just a number (section 0a), and
 * writing that out at each site is three lines the reader has to check every time. `err` may be
 * NULL, which is how a caller says it will not be showing the message to anyone. */
iso_err iso_errf(char *err, size_t errsize, iso_err rc, const char *fmt, ...) ISO_PRINTF(4, 5);

/* Translate a positive errno into the closest `iso_err`. */
iso_err iso_err_from_errno(int e);

/* ------------------------------------------------------------------ allocation
 *
 * The x* helpers abort on allocation failure. They are for start-up and for allocations whose
 * size is bounded by configuration; anything sized by a peer or by user data must use plain
 * malloc and handle NULL.
 */
void *iso_xmalloc(size_t n) ISO_MALLOC_LIKE;
void *iso_xcalloc(size_t n, size_t size) ISO_MALLOC_LIKE;
void *iso_xrealloc(void *p, size_t n);
char *iso_xstrdup(const char *s) ISO_MALLOC_LIKE;
void *iso_xmemdup(const void *p, size_t n) ISO_MALLOC_LIKE;

/* Aligned allocation; `align` must be a power of two. Free with iso_aligned_free(). */
void *iso_aligned_alloc(size_t align, size_t n) ISO_MALLOC_LIKE;
void iso_aligned_free(void *p);

/* ------------------------------------------------------------------ strings */

/* BSD-style bounded copy/append. Both return the length they tried to create, so a return
 * value >= dstsize means the result was truncated. */
size_t iso_strlcpy(char *dst, const char *src, size_t dstsize);
size_t iso_strlcat(char *dst, const char *src, size_t dstsize);

/* Make a fixed-size field from an untrusted source usable as a string.
 *
 * Section 0b rule 4: the reader terminates, the writer is never trusted to have. A peer that
 * fills all 64 bytes of a host label with no NUL makes every `%s` that reads it walk into
 * whatever follows -- a crash, and a way to get memory that never meant to leave the process
 * printed into a log or a table. Bytes that are not printable ASCII become '?', because these
 * end up on terminals and in log lines and a field containing an escape sequence or a newline is
 * a field that can forge either.
 *
 * Applied once where the data enters -- at the decoder, not at each use -- so that nothing
 * downstream has to remember. */
void iso_str_sanitize(char *s, size_t size);

/* Trim ASCII whitespace in place; returns a pointer into `s`. */
char *iso_strtrim(char *s);

bool iso_str_eq_ci(const char *a, const char *b);
bool iso_str_starts_with(const char *s, const char *prefix);
bool iso_str_ends_with(const char *s, const char *suffix);

/* Parse a size with an optional binary suffix (k/K/m/M/g/G/t/T, optionally followed by "i"
 * and/or "b"). "4G" -> 4294967296. Returns false on overflow or trailing garbage. */
bool iso_parse_size(const char *s, uint64_t *out);

/* Parse a duration with an optional suffix (ns/us/ms/s/m/h/d; bare numbers are seconds).
 * Returns false on overflow or trailing garbage. */
bool iso_parse_duration_ns(const char *s, uint64_t *out);

/* Parse a signed/unsigned integer; base 0 accepts 0x and 0 prefixes. */
bool iso_parse_i64(const char *s, int base, int64_t *out);
bool iso_parse_u64(const char *s, int base, uint64_t *out);

/* Accepts 1/0, true/false, yes/no, on/off, enable/disable (case-insensitive). */
bool iso_parse_bool(const char *s, bool *out);

/* Format a byte count into `buf` as e.g. "4.0 GiB". Returns `buf`. */
char *iso_fmt_bytes(char *buf, size_t bufsize, uint64_t bytes);

/* The exact inverse of iso_parse_size: "16K", "4G", "1536" -- the largest suffix that divides the
 * count evenly, no rounding and no space. For settings rather than measurements, so what a command
 * prints can be typed straight back into the command that sets it. Returns `buf`. */
char *iso_fmt_size(char *buf, size_t bufsize, uint64_t bytes);

/* A size threshold for a listing: iso_fmt_size when it is a whole unit ("16K"), else to a tenth
 * of a KiB ("15.9K") -- a derived threshold is rarely round, and a bare byte count is unreadable. */
char *iso_fmt_threshold(char *buf, size_t bufsize, uint64_t bytes);

/* ------------------------------------------------------------------ little-endian access
 *
 * All on-disk and on-wire structures are little-endian. These helpers work on unaligned memory
 * so decoders can point straight into a receive buffer. The load/store pairs below assume a
 * little-endian host, which the build already requires (x86-64 only).
 */
ISO_STATIC_ASSERT(__BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__, "little-endian host assumed");

static inline uint16_t iso_get_u16le(const void *p)
{
	uint16_t v;
	memcpy(&v, p, sizeof v);
	return v;
}

static inline uint32_t iso_get_u32le(const void *p)
{
	uint32_t v;
	memcpy(&v, p, sizeof v);
	return v;
}

static inline uint64_t iso_get_u64le(const void *p)
{
	uint64_t v;
	memcpy(&v, p, sizeof v);
	return v;
}

static inline void iso_put_u16le(void *p, uint16_t v)
{
	memcpy(p, &v, sizeof v);
}

static inline void iso_put_u32le(void *p, uint32_t v)
{
	memcpy(p, &v, sizeof v);
}

static inline void iso_put_u64le(void *p, uint64_t v)
{
	memcpy(p, &v, sizeof v);
}

/* Big-endian access: isokv keys are stored big-endian so byte order equals numeric order. */

static inline uint32_t iso_get_u32be(const void *p)
{
	uint32_t v;
	memcpy(&v, p, sizeof v);
	return __builtin_bswap32(v);
}

static inline uint64_t iso_get_u64be(const void *p)
{
	uint64_t v;
	memcpy(&v, p, sizeof v);
	return __builtin_bswap64(v);
}

static inline void iso_put_u32be(void *p, uint32_t v)
{
	uint32_t b = __builtin_bswap32(v);
	memcpy(p, &b, sizeof b);
}

static inline void iso_put_u64be(void *p, uint64_t v)
{
	uint64_t b = __builtin_bswap64(v);
	memcpy(p, &b, sizeof b);
}

/* ------------------------------------------------------------------ misc */

/* Constant-time comparison for MACs and secrets. Returns true when equal. */
bool iso_ct_eq(const void *a, const void *b, size_t n);

/* Zero memory in a way the compiler may not elide. */
void iso_memzero(void *p, size_t n);

/* ------------------------------------------------------------------ whole writes
 *
 * `pwrite` may write fewer bytes than asked. Three loops in this tree resumed such a write and two
 * of them resumed it **wrongly**, advancing the file offset while leaving the buffer pointer at the
 * start -- so a short write put the head of the block back down at the shifted offset and dropped
 * the tail. There is now one loop, and it is here so there is nowhere for a fourth to drift.
 *
 * A zero-byte return is an error rather than something to retry: retrying it is an infinite loop,
 * and a write at the very end of a fixed-size region is exactly where a device returns one (plan
 * section 23). Returns 0, or errno. */
int iso_pwrite_full(int fd, const void *buf, size_t len, uint64_t off);

#ifdef ISO_DEBUG
/* Substituted by tests so a short write can actually be *caused* rather than reasoned about; NULL
 * is the real `pwrite`. The loop above cannot be tested any other way -- a short write on a
 * regular file needs a file-size limit, and the limit that shortens the first write fails the
 * second, so the resumption never runs. Debug builds only. */
extern ssize_t (*iso_pwrite_hook)(int fd, const void *buf, size_t len, uint64_t off);
#endif

/* Compare in time that does not depend on where the difference is.
 *
 * Used wherever a comparison result would otherwise leak a secret one byte at a time: a MAC that
 * fails on the first wrong byte tells an attacker which byte was wrong, and a few thousand tries
 * turns that into the whole value. */
bool iso_mem_eq_const(const void *a, const void *b, size_t n);

/* Fill `buf` with cryptographically strong random bytes; aborts if the kernel cannot provide
 * them, since every caller (uuids, nonces, session keys) needs them to make progress. Every
 * secret, key, nonce and token this project makes itself is drawn from here: never from `iso_rng`,
 * which is seedable and whose state its output gives away (rng.h). OpenSSL draws its own, and
 * a certificate's serial from RAND_bytes (tls.c). */
void iso_random_bytes(void *buf, size_t n);

#ifdef ISO_DEBUG
/* What `iso_random_bytes` reads instead of getrandom(2) when set; NULL is the kernel. A test seam
 * so a test can know the bytes a secret or a nonce must be -- the only way to tell a value drawn
 * from the kernel from one made out of it -- and can make the kernel fail, which the code must
 * answer by stopping. Debug builds only: a release build has no such pointer to aim. */
extern ssize_t (*iso_getrandom_hook)(void *buf, size_t n, unsigned flags);
#endif

/* **The process's descriptor limit, its soft limit raised to its hard one** (RLIMIT_NOFILE; #265,
 * plan 26z), which any process may do. `was` is the soft limit before; `soft` and `hard` are the
 * limits after. (Linux refuses a hard RLIMIT_NOFILE above `fs.nr_open`, so it is never
 * RLIM_INFINITY.) ISO_OK, or the error the raise failed with, `soft` then still `was`. */
iso_err iso_fd_limit_raise(uint64_t *was, uint64_t *soft, uint64_t *hard);

/* **How many descriptors the process holds now** (#265, plan 26z). The size of /proc/self/fd says
 * it (Linux 6.2 and later): a `stat` opens nothing, so it answers at the descriptor limit, where
 * walking the directory fails EMFILE, and it reads no entries, where a walk costs a millisecond
 * at 4,500 descriptors and 15 at 40,000. Where the size is 0 (an older kernel) the entries are
 * counted; and where the walk cannot open the directory for want of a descriptor, the process
 * holds every one it may -- its soft limit -- never 0. */
uint64_t iso_fds_open(void);

/* **A descriptor of its own on the file `fd` names** (#114, plan 28c): a new open file description
 * of the same file -- the same inode, wherever its path has gone since -- opened through
 * /proc/self/fd with `flags` and O_CLOEXEC. Not `dup`, which shares the description and with it the
 * cursor through which the kernel reports a failed writeback: the first sync of a shared
 * description takes the error, whichever user's page met it, and every other sync of that
 * description then returns 0. Two users of one device that must each hear every write error -- the
 * metadata store and the raft log in a metadata vdev -- each hold a description of their own.
 * Returns the descriptor, or -1 with errno. */
int iso_fd_reopen(int fd, int flags);

/* What to do about an `iso_fd_reopen` that failed with `e`, as the end of a sentence: the descriptor
 * limit's remedy for EMFILE and ENFILE, /proc's for ENOENT, and "" for any other. */
const char *iso_fd_reopen_remedy(int e);

/* **A rename or a create made durable** (#129, plan 28c). A file synced and then renamed over the
 * old one, or created, is on the disk only once the directory that names it is: until then a power
 * cut can bring the old name back, or none -- on ext4 the rename waits for the journal's next
 * commit, and btrfs promises nothing. `iso_fsync_dir` syncs the directory `dir`;
 * `iso_fsync_parent` the one that holds `path` (its name taken up to the last '/', "." when there is
 * none). Each returns 0, or the errno that failed: a failure is the failure of the rename or the
 * create it follows, never retried, as no failed sync is. A filesystem that has no directory sync
 * (fsync says EINVAL) is 0: there is nothing more to be had of it. */
int iso_fsync_dir(const char *dir);
int iso_fsync_parent(const char *path);

/* What a message about a failed directory sync ends with, after the errno's words and a period: the
 * filesystem's refusal is the disk's or the filesystem's to answer (#129's review, plan 28c). */
#define ISO_FSYNC_REMEDY                                                                         \
	"The filesystem would not make the name durable, so a power cut could take it back: check " \
	"the disk (the kernel log, `smartctl`) and the filesystem, then try again"


/* **A datadir's own entry made durable**: the directory that holds it synced, the same, except that
 * one this process may not open (EACCES -- a daemon that is not root, under a directory it cannot
 * read) is not a failure: the datadir is the node's, its parent is not, and the entry is durable
 * once the filesystem commits, as every entry was before #129. Then `warn` says so with the remedy,
 * and 0 is returned; otherwise `warn` is "" and the result is iso_fsync_parent's. */
int iso_fsync_datadir(const char *datadir, char *warn, size_t warnsize);

/* **A path an operator names is written only if it is a file** (#542, #544, plan 28f). Run as
 * root, a tool that opens a caller's path with O_TRUNC writes into a block device named by
 * mistake, and one that renames over it unlinks the node. These refuse anything but an absent path
 * or a regular file, by kind, with the remedy in `err`; each returns 0 (or a descriptor) on success
 * and -1 with `err` filled otherwise. The full contracts are at the definitions in util.c. */
const char *iso_file_kind(unsigned mode);
int iso_path_replaceable(const char *path, char *err, size_t errsize);
int iso_open_replaceable(const char *path, unsigned mode, char *err, size_t errsize);
int iso_create_new(const char *path, unsigned mode, char *err, size_t errsize);
int iso_rename_replaceable(const char *from, const char *to, char *err, size_t errsize);

#ifdef ISO_DEBUG
/* Called with each directory `iso_fsync_dir` is about to sync, when set: how a test that cannot cut
 * the power sees which syncs a path made. It returns 0 for the sync to be made, or an errno that
 * stands in for the sync's result, so that a test reaches a site's failure. Debug builds only. */
extern int (*iso_fsync_dir_hook)(const char *dir);
#endif

/* **An accept that failed for want of a descriptor or of memory** (EMFILE, ENFILE, ENOBUFS,
 * ENOMEM; #268, plan 26z): one a listener backs off from rather than arm the next accept at once,
 * since io_uring's accept takes its descriptor before it waits and so fails at once at the limit,
 * however often it is asked. And what to do about one, for the line that says so: at the
 * process's limit the descriptors held, both limits and the remedy. */
bool iso_accept_short(int err);
void iso_accept_short_remedy(int err, char *out, size_t n);

/* Population count / integer log2 helpers. iso_ilog2(0) is 0. */
static inline unsigned iso_popcount64(uint64_t v)
{
	return (unsigned)__builtin_popcountll(v);
}

static inline unsigned iso_popcount32(uint32_t v)
{
	return (unsigned)__builtin_popcount(v);
}

static inline unsigned iso_ilog2(uint64_t v)
{
	return v ? 63u - (unsigned)__builtin_clzll(v) : 0u;
}

static inline bool iso_is_pow2(uint64_t v)
{
	return v != 0 && (v & (v - 1)) == 0;
}

static inline uint64_t iso_round_up_pow2(uint64_t v)
{
	if (v <= 1)
		return 1;
	return 1ULL << (64 - (unsigned)__builtin_clzll(v - 1));
}

#endif /* ISO_COMMON_UTIL_H */
