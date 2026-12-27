/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * crashfs: an LD_PRELOAD shim that simulates losing power, in the spirit of
 * Jepsen's LazyFS and of ALICE.
 *
 * For files under $CRASHFS_ROOT it keeps what a disk would really hold:
 *  - file data is durable up to the size it had at its last fsync/fdatasync;
 *    regions rewritten in place since then are dirty;
 *  - creating (a file, a directory or a hard link: link and linkat), renaming and removing a directory entry is
 *    durable only after an fsync of that directory. A call that fails changes nothing the shim keeps (round 16).
 * On a "power loss" it truncates every file to its durable size, gives the
 * dirty regions their old bytes back (a real disk keeps old or new pages of a
 * sector it was rewriting, never blank ones; CRASHFS_REWRITE=zero zeroes them,
 * harsher than any disk), undoes every directory change that was not made
 * durable, newest first, and exits at once.
 *
 * A power loss happens with probability $CRASHFS_PROB at each tracked
 * operation (after $CRASHFS_WARMUP of them), or at the next one after
 * SIGUSR2. Every tracked operation runs under one lock, so no thread can
 * write while the state is being rolled back. writev and pwritev are tracked
 * too (gathered into one write or pwrite): the Raft log appends with
 * pwritev, and one that ran past the lock while the power loss cut its file
 * left a hole of zeros under a later record that the process then read back.
 *
 * With CRASHFS_MODE=eio the fault is an I/O error instead, the way Linux
 * reports a failed writeback ("fsyncgate", PostgreSQL 2018): at the point
 * where a power loss would happen, the next write, pwrite, fsync or fdatasync
 * of a tracked file fails with EIO (a write after storing half of its bytes).
 * From then on that file or directory lies, in the worst way Linux allows:
 * its syncs return 0 but make nothing durable, because the kernel dropped the
 * pages and cleared the error. When the process exits, everything not made
 * durable is rolled back as in a power loss, so a write acknowledged after
 * the error, on the strength of a sync that lied, is lost and a checker sees
 * it. One fault per process; SIGUSR2 after it is a power loss at the next
 * tracked operation, for a process that carries on. With $CRASHFS_EIO_ONLY, only files whose name
 * starts with it fail (e.g. "wal_"); with $CRASHFS_EIO_ON, only that call (write, pwrite, fsync, fdatasync
 * or syncfs). If $CRASHFS_MARK is set, the path of the
 * file that failed is written there, so a harness knows the fault happened.
 *
 * $CRASHFS_PULL_FILE: a SIGUSR2 that reaches the shim appends "pid N power loss requested by SIGUSR2" there as it is
 * delivered (the process loses power at its next file operation, or by its own odds just before: exit 99), so a harness counts the
 * plugs it pulled from what the shim did, not from what it sent, and a loss that the shim's own odds drew in the same moment
 * is not lost to the count.
 * $CRASHFS_IGNORE_USR2=1 makes the shim ignore SIGUSR2 (a self-test of that count); =2 makes it honour the signal and not log the
 * plug (the loss is as sudden as ever, the harness has no proof of it: whatever the speed of the file system, the plug is there and not counted).
 *
 * With CRASHFS_TEAR=1 a power loss keeps what a real disk may keep rather
 * than the least it must (each choice drawn from $CRASHFS_SEED):
 *  - of a file's unsynced appends, a random prefix: none, all, or up to a
 *    512-byte sector boundary (the page cache writes back in any order, but
 *    a sector is written whole);
 *  - or, at random, nothing after the durable end but garbage up to the end
 *    of the sector that holds it (that sector was being written when the
 *    power went; the bytes before the durable end were synced and stay);
 *  - of the sectors rewritten in place since the last sync, each one old or
 *    new at random (MANIFEST is rewritten in place);
 *  - of the directory operations not made durable, a random subset, in the
 *    order they were made for each name: once one on a name is undone,
 *    every later one on that name (or inside it) is undone too.
 * $CRASHFS_UNDO_ONE=k replaces that random subset by a chosen one: every directory operation not made durable is kept but the
 * k-th of them (0-based, oldest first), which is undone with whatever it forces (later ones on its names); k at or past their
 * number keeps them all. $CRASHFS_UNDO_COUNT=FILE then gets their number, written at the power loss, so a harness steps k from
 * 0 up to it. A sweep of power losses at every step with fixed seeds finds a window like "the intent's unlink kept, one of
 * its renames lost" only by the luck of the draws (a reorder of the draws once hid test_drops' ttlunlinkfirst); this finds it
 * at every step where it exists.
 *
 * A file's record (its durable size, its lie after an EIO, its kept old sectors) is found by its inode, and an inode is
 * freed and given to a new file while the process runs. Three belts keep a new file from inheriting a dead one's record,
 * each with a case of tests/test_crashfs.c `reuse` where it alone stands between them: a file created through the shim's
 * open starts a fresh record (file_renew in file_get; `reuse-open`: the old file freed where the shim did not see it); a
 * durable unlink of a file's last name drops its record (do_sync; `reuse-unseen`: the new file made where the shim does not
 * see it, then renamed through it); a close of a tracked descriptor of a file with no name left drops the record a write
 * through it re-made after that unlink (close; `reuse-close`). Known limit: a file whose death the shim did not see (a raw
 * unlink, glibc's remove) and whose inode then goes to a file whose birth it did not see either (mkstemp and mkostemp create
 * through glibc's internal open, which LD_PRELOAD does not reach: server/chunksrv.c chunksrv_stage, server/tsdbd.c) inherits
 * the record at its first rename through the shim. No tsdb path removes a tracked file unseen.
 *
 * A duplicate of a tracked descriptor (dup, dup2, dup3, fcntl F_DUPFD) is the same file: syncing it makes the file
 * durable (the Raft log of tsdbd --cluster hands duplicates of its segments to a worker to sync).
 *
 * syncfs of a tracked file or directory makes everything on its file system
 * durable (files that lie after an injected EIO excepted), and is a point
 * where the EIO can be injected.
 *
 * The dirty regions that rewrote durable bytes get those bytes back at a power loss, not zeros (what a disk keeps
 * of an in-place overwrite: old or new, never blank: round 13, the default; CRASHFS_REWRITE=old says it too); data
 * past the durable size is cut, and what a file system may return there (zeros, a hole) is all that is made up.
 * Without CRASHFS_TEAR (no kept prefixes, no mixed sectors), so a log append never synced is lost for certain, and
 * a rewritten hard-state slot is not blank. CRASHFS_REWRITE=zero gives the old harsher default: the rewritten
 * region (never a byte nobody rewrote) comes back as zeros.
 *
 * A file is found by the identity of the descriptor's inode, not by the name the descriptor was opened under: a write,
 * truncate or sync through a descriptor that is still open on a file that was renamed since (or whose old name now
 * names another file) is that file's, and an fsync then makes the renamed file durable.
 *
 * With CRASHFS_AT_EXIT=1 the power also fails as the process exits normally:
 * what a command reported done must already be durable. With $CRASHFS_EXIT_MARK set, the process that rolled
 * back at its exit creates `<that path>.<pid>` (per pid: a helper the process started inherits the shim and
 * rolls back on its own), so a harness can tell an exit that was a power cut from a `_exit`, which skips the
 * destructor and cuts nothing.
 * With $CRASHFS_EIO_DIR, only files below that directory fail (CRASHFS_EIO_ONLY and it both apply).
 *
 * A process that dies does not take the power with it: what it wrote and never synced stays readable in the page cache, and
 * the next process finds it there, durable or not. $CRASHFS_STATE=FILE carries that over: a process that ends without a power
 * loss writes there what is not durable (the records of files and directory operations below), and the next one that is started
 * with it, on the same tree (each file is checked by its inode), goes on from it, so its syncs make the earlier life's writes
 * durable and its power loss (CRASHFS_AT_EXIT, CRASHFS_PROB) takes away what nobody ever synced. FILE is removed as it is read.
 * One process at a time: a helper that a process starts must not inherit the variable. For a process that dies BESIDE one that runs
 * (a command line tool and the server that has the files open) the running one calls crashfs_give() before it starts the other and
 * crashfs_take() after the other's end (dlsym): the state goes from the one to the other and back, and meanwhile every tracked
 * operation of the giver waits. The two ways to come to such a state:
 *  - CRASHFS_MODE=kill: the process dies (exit 98, no handler runs) at the operation CRASHFS_PROB and _WARMUP choose; with
 *    CRASHFS_EIO_ONLY, _ON or _DIR at the next write or sync that they name, just before it is done (and with _ONLY, in both
 *    modes, not at a sync that has nothing left to do: one that settles what an earlier life left, before the write that is meant);
 *  - CRASHFS_MODE=eio: the file whose write or sync failed goes on lying in the next process, as the pages it left in the
 *    cache do: they are clean, so no later sync writes them or says a word. (Without CRASHFS_STATE the exit is a power loss, as ever.)
 * posix_fadvise(POSIX_FADV_DONTNEED) of a lying file drops those clean pages: reads give what the disk holds, zeros where the
 * file had grown past it (the size in memory stays), and once the whole file was dropped it is an honest one again. Of a file that does
 * not lie it drops nothing that matters: its unsynced pages are dirty, and the kernel keeps those.
 * CRASHFS_LIE=pages: a lying file loses only what was written before the error. The pages written after it are dirty again, so a sync
 * makes those, whole pages of 4096 bytes, durable: a record appended in a later page than the lost one lies behind a hole of zeros.
 *
 * What a real page cache does and this one does not, so no test under it says anything about it:
 *  - an error that nobody has seen is reported once more, to the next process that syncs the file: a real start can get EIO
 *    from its first fdatasync where the shim returns 0 (the shim's own EIO in a second life, CRASHFS_EIO_ONLY, stands for
 *    it);
 *  - the kernel drops clean pages whenever it wants the memory, so the bytes of a failed sync may vanish between two reads of
 *    one process. Here they vanish at a DONTNEED or at the power loss only;
 *  - a DONTNEED returns 0 and leaves the pages that another process has mapped, or is writing back. Here it always drops them;
 *  - two processes that write one file at the same time. give and take pass the state between two that take turns;
 *  - a directory after a failed fsync. Here it lies for ever and no call shows its disk (there is none on Linux either), so
 *    what a later life makes in it is lost at the power loss, however often it syncs. ext4 and XFS shut the file system down
 *    when the journal cannot be written: harsher here than there.
 *
 * With CRASHFS_MODE=misdirect there is no power loss; instead, with
 * probability $CRASHFS_MD_RATE per write, pwrite, read or pread of a regular
 * file inside $CRASHFS_ROOT, the I/O goes to the wrong place, as a disk or a
 * controller with a firmware bug may send it (misdirected I/O):
 *  - a write: one chunk of it (512 or 4096 bytes, or all of a smaller write,
 *    at an aligned or unaligned offset) lands at another offset of the same
 *    file, or in another file of the same directory (at a random offset or at
 *    the one it was meant for), clamped to that file's size. The chunk's own
 *    place keeps its old bytes (zeros where the write extended the file); the
 *    call reports success;
 *  - a read: one chunk of the buffer comes from another offset of the same
 *    file (a transient fault: the next read is right);
 *  - a part file (*.part), which tsdb reads through a read-only shared
 *    mapping whose loads no shim can see: with probability
 *    $CRASHFS_MD_MAP_RATE (default 0.05) its mmap returns a private copy of
 *    the file with one chunk taken from another offset, as a page misread
 *    into the page cache would be until it is evicted. The copy does not see
 *    later writes to the file; parts are never written after they are named.
 * $CRASHFS_MD_FILES=parts limits the faults to part files (as source and as
 * destination), =noparts to every other file. Every fault is appended to
 * $CRASHFS_MD_LOG (else stderr) as one line: pid, kind, file, offsets and
 * length, so a checker can tie what it sees to a fault.
 *
 * One chosen fault, for the self-heal tests (design heal 12.1): $CRASHFS_MD_TARGET=FILE:OFF:LEN[:write|map] (in misdirect
 * mode, with $CRASHFS_MD_RATE=0 and $CRASHFS_MD_MAP_RATE=0 for no random ones; FILE is the end of the path, no colon in it). Deterministic and
 * once per process (a fault line "target ..." is logged):
 *  - write (the default): the first write, pwrite, writev or pwritev to FILE that touches [OFF, OFF + LEN) is lost
 *    whole: the call reports success (a write() moves the file position on), nothing reaches the file, as a controller
 *    that dropped it would. The next one is as honest as any (on an O_APPEND descriptor the size does not grow, so the
 *    NEXT append lands where the lost one should have: later offsets shift);
 *  - map: the first mmap of the whole of FILE, read only and shared, is a private copy in which every byte of
 *    [OFF, OFF + LEN) is flipped (xor 0xff), as a bad page of the page cache would be, the file itself untouched; a
 *    later mapping is the real file. The copy is not connected to the file (a write of the range does not replace it,
 *    unlike a page cache); src/part.c's part_test_private_restore is the model of that for a part.
 * CRASHFS_MUTANT=mdtanyrange, mdtanyfile, mdtrepeat, mdtnoflip plant the bugs that tests/test_crashfs.c `target` catches,
 * nofort (glibc's fortified open and read names not tracked) the one that `fortified` catches.
 */
#define _GNU_SOURCE
#include <dirent.h>
#include <dlfcn.h>
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <pthread.h>
#include <signal.h>
#include <stdarg.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <sys/types.h>
#include <sys/uio.h>
#include <time.h>
#include <unistd.h>

#define MAX_FDS 65536
#define MAX_FILES (1 << 18)   /* live files (a server of the soak holds 25000: retired parts wait for their lifetime) */
#define MAX_OPS 4000000       /* live directory operations (a directory fsync retires the durable ones: compact_dops) */
#define ARENA_MAX ((size_t)1 << 31) /* their paths (an array of PATH_MAX each was 16 KB an operation) */

typedef struct file {
    dev_t dev;
    ino_t ino;
    const char *path; /* never NULL; set by file_path_set only (an array of PATH_MAX here was 4 KB of memory per file) */
    int pcls;         /* its size class in the path pool, -1: none */
    off_t durable;
    struct dirty_ext {
        off_t off, len;
    } *dirty; /* CRASHFS_REWRITE=zero only: the regions rewritten in place (or cut) since the last sync */
    int ndirty, capdirty;
    bool used;
    unsigned next; /* the next record (index + 1) of the same bucket of file_tab */
    bool lying; /* after an injected EIO: syncs succeed without making anything durable */
    struct old_sector *old; /* CRASHFS_TEAR or the old-bytes default: durable sectors rewritten since the last sync, as they were */
    size_t nold, capold;
    unsigned tsave;  /* open(O_TRUNC) of a durable file: the id of the copy of what a power loss brings back (0: none), until the file is synced */
    off_t tsave_len; /* its length */
    off_t *relit; /* CRASHFS_LIE=pages: the pages of a lying file written since the error, not synced yet */
    size_t nrelit, caprelit;
    size_t tsave_ndops; /* how many directory operations there were when the truncation was made (CRASHFS_TEAR: a rename after it that survives takes it along) */
} file;

#define SECTOR 512
struct old_sector {
    off_t off;
    unsigned char data[SECTOR];
};

typedef enum { OP_CREATE, OP_RENAME, OP_UNLINK, OP_MKDIR, OP_LINK, OP_RMDIR } op_kind;

/* The paths of an operation live in one arena (offsets, 0: none): an operation used to carry four PATH_MAX arrays, 16 KB
 * each, never freed, and a soak under the shim grew by 2 to 5 MB/s per server (rv-harn). compact_dops gives back what a
 * directory fsync made durable. */
typedef struct dirop {
    op_kind kind;
    size_t dir;   /* the directory whose fsync makes it durable */
    size_t a;     /* created / renamed from / removed */
    size_t b;     /* renamed to */
    size_t saved; /* a file this op replaced or removed, kept aside */
    bool done;            /* made durable */
    bool undone;          /* rolled back by the power loss */
    bool isdir;           /* a RENAME of a directory (or of something that could not be told): only these move other paths */
    dev_t dev;            /* a RENAME: the file that was moved (tsave_carried) */
    ino_t ino;
} dirop;

static pthread_mutex_t lock = PTHREAD_MUTEX_INITIALIZER;
static char root[PATH_MAX];
static size_t rootlen;
static bool active;
static pid_t init_pid;
static double prob;
static long warmup, ops;
static uint64_t rng;
static volatile sig_atomic_t crash_requested;
static bool tear; /* CRASHFS_TEAR=1 */
static bool rewrite_zero; /* CRASHFS_REWRITE=zero: the regions rewritten in place come back as zeros (harsher than a disk); else as they were */
static unsigned tear_prefix, tear_garbage, tear_old, tear_kept; /* what the power loss kept, for the message */
static long undo_one = -1;          /* CRASHFS_UNDO_ONE: the one unsynced directory operation undone (-1: drawn at random) */
static char undo_count[PATH_MAX];   /* CRASHFS_UNDO_COUNT: where their number goes at the power loss */
static bool eio_mode, eio_done; /* CRASHFS_MODE=eio, and the error was injected */
static bool kill_mode;          /* CRASHFS_MODE=kill: the process dies where the EIO would be injected, the power stays on */
static bool lie_pages;          /* CRASHFS_LIE=pages */
static char state_file[PATH_MAX]; /* CRASHFS_STATE */
static bool loss_at_exit;       /* CRASHFS_AT_EXIT=1 */
static bool md_mode;            /* CRASHFS_MODE=misdirect */
static double md_rate, md_map_rate;
static int md_files; /* 0: every file, 1: parts only, 2: all but parts */
static char md_log[PATH_MAX];
static struct { /* CRASHFS_MD_TARGET */
    char file[PATH_MAX];
    off_t off;
    size_t len;
    int kind; /* 0: lose a write, 1: flip in a mapping */
    bool set, done;
} mdt;
static char lying_dir[PATH_MAX]; /* a directory whose syncs lie after the error */
static char mark[PATH_MAX], eio_only[64], eio_on[16], eio_dir[PATH_MAX], exit_mark[PATH_MAX];
static unsigned mark_slow_ms; /* CRASHFS_MARK_SLOW_MS: the mark file is created this long before its line is written (a thread that waits for a CPU does the same) */
static unsigned sync_delay_ms; /* CRASHFS_SYNC_DELAY_MS: test-only delay injected into non-WAL fsyncs under lock */
static char *fdpath[MAX_FDS];
static uint8_t fd_wal[MAX_FDS]; /* 1 when fdpath[fd] names a wal_*.log file (atomic for pre-lock reads) */
/* the file a tracked descriptor was opened on (round 14). A descriptor closed by a call the shim does not see (closedir
 * of a dup'ed directory descriptor; fclose) leaves its entry behind, and the next socket, pipe or eventfd of that number
 * would be taken for the file: a worker's wake-up write failed "on the directory" with EIO, the server went on, and the
 * harness reported a server that did not fail-stop. fd_tracked checks the descriptor still is that file. */
static dev_t fddev[MAX_FDS];
static ino_t fdino[MAX_FDS];
static int max_fd;
static file *files;
static size_t nfiles, files_free; /* no record below files_free is free */
#define FILE_TAB (1 << 16)
static unsigned *file_tab; /* records by inode (index + 1, 0: none): a write, a sync and an open each ask for theirs under the lock */
static dirop *dops;
static size_t ndops;
static char *arena;
#define COMPACT_MIN 4096
static size_t arena_used = 8, compact_at = COMPACT_MIN;
/* For tests/test_crashfs.c, whose random sequences compare a shim that compacts all the time with one that never does:
 * CRASHFS_COMPACT_AT=N compacts at every operation once N are recorded (0: never), CRASHFS_MAX_FILES and CRASHFS_ARENA_MAX
 * lower the limits, and CRASHFS_MUTANT plants a bug that retires one record too many (compact_dops). */
static long compact_fixed = -1;
static size_t max_files = MAX_FILES, arena_max = ARENA_MAX;
static const char *mutant = "";
#define PA(off) ((off) ? arena + (off) : "")
#define OP_A(d) PA((d)->a)
#define OP_B(d) PA((d)->b)
#define OP_SAVED(d) PA((d)->saved)
#define OP_DIR(d) PA((d)->dir)
static size_t *dren, ndren, capdren; /* the indexes in dops of the RENAMEs of directories, in order (op_now walks only these) */
static unsigned saved_counter;

#define REAL(name) static __typeof__(name) *real_##name
REAL(open);
REAL(read);
REAL(pread);
REAL(mmap);
REAL(openat);
REAL(write);
REAL(pwrite);
REAL(writev);
REAL(pwritev);
REAL(fsync);
REAL(fdatasync);
REAL(syncfs);
REAL(rename);
REAL(renameat);
REAL(unlink);
REAL(unlinkat);
REAL(close);
REAL(dup);
REAL(dup2);
REAL(dup3);
REAL(fcntl);
REAL(mkdir);
REAL(mkdirat);
REAL(rmdir);
REAL(ftruncate);
REAL(closedir);
REAL(posix_fadvise);

static volatile sig_atomic_t power_losing; /* the power loss is rolling files back: another thread that reads a mapping of one gets SIGBUS */
static volatile sig_atomic_t usr2_seen; /* only a SIGUSR2 sets it: the power loss line says so (jepsen counts the nemesis's own) */
static char pull_file[PATH_MAX];        /* $CRASHFS_PULL_FILE: a line per power loss that a SIGUSR2 asked for, written by the shim */
static char cut_file[PATH_MAX];         /* $CRASHFS_CUT_FILE: "<pid> <start_ns> <end_ns> [<e_prev_ns> <nspans> <s:e>...]\n" per power loss */
static int ignore_usr2;                 /* $CRASHFS_IGNORE_USR2: 1: a shim that does not honour the pull, 2: one that honours it and does not log it (jepsen's self-test of its count) */

#define WAL_INFLIGHT_MAX 8
#define WAL_SPAN_MAX 16
struct wal_io_span {
    int64_t s, e;
};
static int64_t wal_inflight_ns[WAL_INFLIGHT_MAX];
static struct wal_io_span wal_spans[WAL_SPAN_MAX];
static size_t wal_nspans;
static int64_t wal_sync_last_ns, wal_sync_prev_ns;
static int64_t cut_e_prev_ns;
static struct wal_io_span cut_spans[WAL_SPAN_MAX + WAL_INFLIGHT_MAX];
static size_t cut_nspans;
static int cut_wal_ready;

static uint8_t is_wal_log_path(const char *p)
{
    if (!p)
        return 0;
    const char *base = strrchr(p, '/');
    base = base ? base + 1 : p;
    size_t len = strlen(base);
    return (len > 8 && strncmp(base, "wal_", 4) == 0 && strcmp(base + len - 4, ".log") == 0) ? 1 : 0;
}

static int64_t crash_mono_ns(void)
{
    struct timespec ts;
    if (clock_gettime(CLOCK_MONOTONIC, &ts) != 0)
        return 0;
    return (int64_t)ts.tv_sec * 1000000000LL + ts.tv_nsec;
}

static int wal_io_enter(int fd, int64_t *t0_out)
{
    *t0_out = 0;
    if (!cut_file[0] || fd < 0 || fd >= MAX_FDS || !__atomic_load_n(&fd_wal[fd], __ATOMIC_ACQUIRE))
        return -1;
    int64_t t0 = crash_mono_ns();
    if (t0 <= 0)
        return -1;
    *t0_out = t0;
    for (int i = 0; i < WAL_INFLIGHT_MAX; i++) {
        int64_t zero = 0;
        if (__atomic_compare_exchange_n(&wal_inflight_ns[i], &zero, t0, false, __ATOMIC_ACQ_REL, __ATOMIC_RELAXED))
            return i;
    }
    return -1;
}

static void wal_span_record_locked(int64_t s, int64_t e)
{
    if (s <= 0 || e <= s)
        return;
    if (wal_nspans > 0 && s <= wal_spans[wal_nspans - 1].e) {
        if (s < wal_spans[wal_nspans - 1].s)
            wal_spans[wal_nspans - 1].s = s;
        if (e > wal_spans[wal_nspans - 1].e)
            wal_spans[wal_nspans - 1].e = e;
        return;
    }
    if (wal_nspans == WAL_SPAN_MAX) {
        memmove(&wal_spans[0], &wal_spans[1], (WAL_SPAN_MAX - 1) * sizeof wal_spans[0]);
        wal_nspans--;
    }
    wal_spans[wal_nspans++] = (struct wal_io_span){.s = s, .e = e};
}

static void wal_io_leave_locked(int slot, int64_t t0, int64_t t1)
{
    if (slot >= 0)
        __atomic_store_n(&wal_inflight_ns[slot], 0, __ATOMIC_RELEASE);
    if (t0 > 0 && t1 > t0)
        wal_span_record_locked(t0, t1);
}

static void wal_cut_freeze_locked(int64_t start_ns)
{
    if (!cut_file[0])
        return;
    size_t m = 0;
    for (size_t i = 0; i < wal_nspans && m < WAL_SPAN_MAX; i++)
        cut_spans[m++] = wal_spans[i];
    for (int i = 0; i < WAL_INFLIGHT_MAX && m < WAL_SPAN_MAX + WAL_INFLIGHT_MAX; i++) {
        int64_t t0 = __atomic_load_n(&wal_inflight_ns[i], __ATOMIC_ACQUIRE);
        if (t0 > 0 && start_ns > t0)
            cut_spans[m++] = (struct wal_io_span){.s = t0, .e = start_ns};
    }
    for (size_t i = 1; i < m; i++) {
        struct wal_io_span cur = cut_spans[i];
        size_t j = i;
        while (j > 0 && cut_spans[j - 1].s > cur.s) {
            cut_spans[j] = cut_spans[j - 1];
            j--;
        }
        cut_spans[j] = cur;
    }
    size_t out = 0;
    for (size_t i = 0; i < m; i++) {
        if (cut_spans[i].s <= 0 || cut_spans[i].e <= cut_spans[i].s)
            continue;
        if (out > 0 && cut_spans[i].s <= cut_spans[out - 1].e) {
            if (cut_spans[i].e > cut_spans[out - 1].e)
                cut_spans[out - 1].e = cut_spans[i].e;
        } else {
            cut_spans[out++] = cut_spans[i];
        }
    }
    if (out > WAL_SPAN_MAX) {
        memmove(&cut_spans[0], &cut_spans[out - WAL_SPAN_MAX], WAL_SPAN_MAX * sizeof cut_spans[0]);
        out = WAL_SPAN_MAX;
    }
    cut_e_prev_ns = wal_sync_prev_ns;
    cut_nspans = out;
    __atomic_store_n(&cut_wal_ready, 1, __ATOMIC_RELEASE);
}

/* The harness's proof of a plug it pulled is written where the signal is delivered, not where the process dies of it: a loss
 * drawn by the shim's own odds on another thread can win the race to the exit (the signal arriving while that loss is rolling
 * back, 2 of 17 pulls of a classes run), and the harness then saw a server that lost power with the pull's line missing.
 * The server loses power either way, and a signal the shim ignored (=1) or a server that was dead (never delivered) leaves no
 * line. Async-signal-safe: raw system calls, the line built by hand. */
static void log_pull_delivered(void)
{
    if (!pull_file[0] || ignore_usr2 == 2)
        return;
    char line[64], digits[16];
    int nd = 0, n = 0;
    long pid = (long)getpid();
    do
        digits[nd++] = (char)('0' + pid % 10);
    while ((pid /= 10) > 0);
    static const char head[] = "pid ", tail[] = " power loss requested by SIGUSR2\n";
    for (size_t i = 0; i < sizeof head - 1; i++)
        line[n++] = head[i];
    while (nd > 0)
        line[n++] = digits[--nd];
    for (size_t i = 0; i < sizeof tail - 1; i++)
        line[n++] = tail[i];
    int fd = (int)syscall(SYS_openat, AT_FDCWD, pull_file, O_WRONLY | O_CREAT | O_APPEND, 0644);
    if (fd >= 0) {
        if (syscall(SYS_write, fd, line, (size_t)n) < 0) {
        }
        syscall(SYS_close, fd);
    }
}

static void on_bus(int sig);
static void state_load(void);

static void on_usr2(int sig)
{
    (void)sig;
    if (ignore_usr2 == 1)
        return;
    int saved = errno;
    usr2_seen = 1;
    log_pull_delivered();
    crash_requested = 1;
    errno = saved;
}

/* Gigabytes of address space, touched only as far as used. Not calloc: a sanitizer's allocator
 * clears it all, which takes seconds when the shim is preloaded into a sanitizer build. */
static void *zeroed(size_t size)
{
    void *p = mmap(NULL, size, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE, -1, 0);
    return p == MAP_FAILED ? NULL : p;
}

/* The paths of the file records, in size classes of 64 bytes to PATH_MAX, each with a list of the free ones: a class never
 * holds more than MAX_FILES, so the pool (address space, touched only as far as used) cannot run out. Not the heap, for
 * the reason at regrow. */
#define PATH_CLASSES 7
#define PATH_POOL ((size_t)MAX_FILES * (64 + 128 + 256 + 512 + 1024 + 2048 + 4096))
_Static_assert(PATH_MAX == 64 << (PATH_CLASSES - 1), "the largest class holds any path");
static char *path_pool, *path_free[PATH_CLASSES];
static size_t path_used;

static void file_path_free(file *f)
{
    if (f->path && f->pcls >= 0) {
        char *p = (char *)f->path;
        memcpy(p, &path_free[f->pcls], sizeof p);
        path_free[f->pcls] = p;
    }
    f->path = "";
    f->pcls = -1;
}

static void file_path_set(file *f, const char *path)
{
    if (f->path && !strcmp(f->path, path))
        return;
    size_t n = strlen(path) + 1;
    int c = 0;
    while (((size_t)64 << c) < n && c < PATH_CLASSES - 1)
        c++;
    if (!f->path || f->pcls != c) {
        file_path_free(f);
        if (path_free[c]) {
            f->path = path_free[c];
            memcpy(&path_free[c], f->path, sizeof path_free[c]);
        } else {
            f->path = path_pool + path_used;
            path_used += (size_t)64 << c;
        }
        f->pcls = c;
    }
    snprintf((char *)f->path, (size_t)64 << c, "%s", path);
}

/* A list that grows (the dirty extents, the kept old sectors) lives in its own mapping, never in the heap: a sanitizer's leak
 * check does not scan the shim's mapped tables (`files`), so a heap block only they point to reads as a leak at the exit of a
 * process that loaded the shim (test_export under ASan: the default old-bytes mode of round 13 keeps sectors in every run). */
static void *regrow(void *p, size_t oldsz, size_t newsz)
{
    void *n = zeroed(newsz);
    if (!n)
        return NULL;
    if (p) {
        memcpy(n, p, oldsz);
        munmap(p, oldsz);
    }
    return n;
}

__attribute__((constructor)) static void init(void)
{
#define LOAD(name) real_##name = dlsym(RTLD_NEXT, #name)
    LOAD(open);
    LOAD(read);
    LOAD(pread);
    LOAD(mmap);
    LOAD(openat);
    LOAD(write);
    LOAD(pwrite);
    LOAD(writev);
    LOAD(pwritev);
    LOAD(fsync);
    LOAD(fdatasync);
    LOAD(syncfs);
    LOAD(rename);
    LOAD(renameat);
    LOAD(unlink);
    LOAD(unlinkat);
    LOAD(close);
    LOAD(dup);
    LOAD(dup2);
    LOAD(dup3);
    LOAD(fcntl);
    LOAD(mkdir);
    LOAD(mkdirat);
    LOAD(rmdir);
    LOAD(ftruncate);
    LOAD(closedir);
    LOAD(posix_fadvise);
    const char *r = getenv("CRASHFS_ROOT");
    if (!r || !realpath(r, root))
        return;
    rootlen = strlen(root);
    prob = getenv("CRASHFS_PROB") ? atof(getenv("CRASHFS_PROB")) : 0;
    warmup = getenv("CRASHFS_WARMUP") ? atol(getenv("CRASHFS_WARMUP")) : 0;
    rng = getenv("CRASHFS_SEED") ? strtoull(getenv("CRASHFS_SEED"), NULL, 10) : (uint64_t)getpid();
    rng = rng * 6364136223846793005ull + 1;
    files = zeroed(MAX_FILES * sizeof *files);
    dops = zeroed(MAX_OPS * sizeof *dops);
    arena = zeroed(ARENA_MAX);
    path_pool = zeroed(PATH_POOL);
    file_tab = zeroed(FILE_TAB * sizeof *file_tab);
    if (!files || !dops || !arena || !path_pool || !file_tab) { /* a shim that tracks nothing undoes nothing: all would pass */
        fprintf(stderr, "crashfs: no address space for the shim's tables: no power loss can be judged\n");
        abort();
    }
    if (getenv("CRASHFS_COMPACT_AT")) {
        compact_fixed = atol(getenv("CRASHFS_COMPACT_AT"));
        compact_at = compact_fixed > 0 ? (size_t)compact_fixed : SIZE_MAX;
    }
    if (getenv("CRASHFS_MAX_FILES") && strtoul(getenv("CRASHFS_MAX_FILES"), NULL, 10) < MAX_FILES)
        max_files = strtoul(getenv("CRASHFS_MAX_FILES"), NULL, 10);
    if (getenv("CRASHFS_ARENA_MAX") && strtoul(getenv("CRASHFS_ARENA_MAX"), NULL, 10) < ARENA_MAX)
        arena_max = strtoul(getenv("CRASHFS_ARENA_MAX"), NULL, 10);
    if (getenv("CRASHFS_MUTANT"))
        mutant = strdup(getenv("CRASHFS_MUTANT"));
    eio_mode = getenv("CRASHFS_MODE") && !strcmp(getenv("CRASHFS_MODE"), "eio");
    kill_mode = getenv("CRASHFS_MODE") && !strcmp(getenv("CRASHFS_MODE"), "kill");
    lie_pages = getenv("CRASHFS_LIE") && !strcmp(getenv("CRASHFS_LIE"), "pages");
    if (getenv("CRASHFS_STATE"))
        snprintf(state_file, sizeof state_file, "%s", getenv("CRASHFS_STATE"));
    if (kill_mode && !state_file[0]) { /* a kill that forgets what was unsynced makes all of it durable: any test would pass */
        fprintf(stderr, "crashfs: CRASHFS_MODE=kill needs CRASHFS_STATE\n");
        abort();
    }
    if (getenv("CRASHFS_EIO_ONLY"))
        snprintf(eio_only, sizeof eio_only, "%s", getenv("CRASHFS_EIO_ONLY"));
    if (getenv("CRASHFS_EIO_ON"))
        snprintf(eio_on, sizeof eio_on, "%s", getenv("CRASHFS_EIO_ON"));
    if (getenv("CRASHFS_EIO_DIR"))
        snprintf(eio_dir, sizeof eio_dir, "%s", getenv("CRASHFS_EIO_DIR"));
    if (getenv("CRASHFS_EXIT_MARK"))
        snprintf(exit_mark, sizeof exit_mark, "%s", getenv("CRASHFS_EXIT_MARK"));
    if (getenv("CRASHFS_MARK"))
        snprintf(mark, sizeof mark, "%s", getenv("CRASHFS_MARK"));
    if (getenv("CRASHFS_MARK_SLOW_MS"))
        mark_slow_ms = (unsigned)atoi(getenv("CRASHFS_MARK_SLOW_MS"));
    tear = getenv("CRASHFS_TEAR") && atoi(getenv("CRASHFS_TEAR")) != 0;
    if (getenv("CRASHFS_UNDO_ONE"))
        undo_one = atol(getenv("CRASHFS_UNDO_ONE"));
    if (getenv("CRASHFS_UNDO_COUNT"))
        snprintf(undo_count, sizeof undo_count, "%s", getenv("CRASHFS_UNDO_COUNT"));
    rewrite_zero = getenv("CRASHFS_REWRITE") && !strcmp(getenv("CRASHFS_REWRITE"), "zero");
    loss_at_exit = getenv("CRASHFS_AT_EXIT") && atoi(getenv("CRASHFS_AT_EXIT")) != 0;
    md_mode = getenv("CRASHFS_MODE") && !strcmp(getenv("CRASHFS_MODE"), "misdirect");
    md_rate = getenv("CRASHFS_MD_RATE") ? atof(getenv("CRASHFS_MD_RATE")) : 0.001;
    md_map_rate = getenv("CRASHFS_MD_MAP_RATE") ? atof(getenv("CRASHFS_MD_MAP_RATE")) : 0.05;
    const char *mf = getenv("CRASHFS_MD_FILES");
    md_files = !mf ? 0 : !strcmp(mf, "parts") ? 1 : !strcmp(mf, "noparts") ? 2 : 0;
    if (getenv("CRASHFS_MD_TARGET")) {
        char t[PATH_MAX + 64];
        snprintf(t, sizeof t, "%s", getenv("CRASHFS_MD_TARGET"));
        char *c = strrchr(t, ':');
        if (c && (!strcmp(c + 1, "write") || !strcmp(c + 1, "map"))) {
            mdt.kind = c[1] == 'm';
            *c = 0;
        }
        char *l = strrchr(t, ':');
        char *o = l ? (*l = 0, strrchr(t, ':')) : NULL;
        if (l && o) {
            *o = 0;
            snprintf(mdt.file, sizeof mdt.file, "%s", t);
            mdt.off = (off_t)strtoull(o + 1, NULL, 10);
            mdt.len = (size_t)strtoull(l + 1, NULL, 10);
            mdt.set = mdt.file[0] && mdt.len > 0;
        }
    }
    if (getenv("CRASHFS_MD_LOG"))
        snprintf(md_log, sizeof md_log, "%s", getenv("CRASHFS_MD_LOG"));
    if (md_mode)
        prob = 0;
    if (getenv("CRASHFS_PULL_FILE"))
        snprintf(pull_file, sizeof pull_file, "%s", getenv("CRASHFS_PULL_FILE"));
    if (getenv("CRASHFS_CUT_FILE"))
        snprintf(cut_file, sizeof cut_file, "%s", getenv("CRASHFS_CUT_FILE"));
    if (getenv("CRASHFS_SYNC_DELAY_MS"))
        sync_delay_ms = (unsigned)atoi(getenv("CRASHFS_SYNC_DELAY_MS"));
    ignore_usr2 = getenv("CRASHFS_IGNORE_USR2") ? atoi(getenv("CRASHFS_IGNORE_USR2")) : 0;
    signal(SIGUSR2, on_usr2);
    signal(SIGBUS, on_bus);
    init_pid = getpid();
    if (state_file[0])
        state_load();
    active = true;
}

static double urand(void)
{
    rng ^= rng << 13;
    rng ^= rng >> 7;
    rng ^= rng << 17;
    return (double)(rng >> 11) / 9007199254740992.0;
}

/* ------------------------------------------------------------- tracking */

/* misdirect mode keeps none of the power-loss state: only which descriptors are its files (md_open) */
static bool tracked(const char *p)
{
    if (!active || md_mode || strncmp(p, root, rootlen) != 0)
        return false;
    return (rootlen == 1 && root[0] == '/') || p[rootlen] == '\0' || p[rootlen] == '/';
}

static void path_of_at(int dirfd, const char *name, char *out)
{
    if (name[0] == '/' || dirfd == AT_FDCWD) {
        if (name[0] == '/')
            snprintf(out, PATH_MAX, "%s", name);
        else {
            char cwd[PATH_MAX];
            snprintf(out, PATH_MAX, "%s/%s", getcwd(cwd, sizeof cwd) ? cwd : ".", name);
        }
        return;
    }
    char link[64], dir[PATH_MAX];
    snprintf(link, sizeof link, "/proc/self/fd/%d", dirfd);
    ssize_t n = readlink(link, dir, sizeof dir - 1);
    dir[n > 0 ? n : 0] = '\0';
    snprintf(out, PATH_MAX, "%s/%s", dir, name);
}

static void dir_of(const char *p, char *out)
{
    snprintf(out, PATH_MAX, "%s", p);
    char *s = strrchr(out, '/');
    if (s && s != out)
        *s = '\0';
}

static void tsave_drop(file *f);

/* A record whose inode was freed and is now another file's: nothing of the dead file (its durable size, its lie after an EIO,
 * its kept old sectors) is the new one's. Inodes are freed while the process runs since a durable unlink removes its kept-aside
 * copy at the directory's fsync (do_sync): before that fix a chunk put whose tmp file got the inode of a tmp that had met an
 * injected EIO inherited its lie, its fsync never counted, and the power loss at exit cut an acknowledged chunk to 0 bytes
 * (test_chunk's eio sweep). */
static void file_renew(file *f, off_t durable)
{
    tsave_drop(f);
    f->durable = durable;
    f->ndirty = 0;
    f->nold = 0;
    f->lying = false;
    f->nrelit = 0;
}

static size_t inode_hash(dev_t dev, ino_t ino)
{
    uint64_t h = ((uint64_t)dev * 0x9e3779b97f4a7c15ull) ^ (uint64_t)ino;
    h ^= h >> 30;
    h *= 0xbf58476d1ce4e5b9ull;
    h ^= h >> 27;
    h *= 0x94d049bb133111ebull;
    h ^= h >> 31;
    return (size_t)h;
}

static file *file_find(dev_t dev, ino_t ino)
{
    for (unsigned i = file_tab[inode_hash(dev, ino) % FILE_TAB]; i; i = files[i - 1].next)
        if (files[i - 1].dev == dev && files[i - 1].ino == ino)
            return &files[i - 1];
    return NULL;
}

/* The inode (dev, ino) is free now, or will be at its last close: its record goes (see the head of the file). */
static void record_drop(dev_t dev, ino_t ino)
{
    file *f = file_find(dev, ino);
    if (!f)
        return;
    unsigned *at = &file_tab[inode_hash(dev, ino) % FILE_TAB];
    while (*at != (unsigned)(f - files) + 1)
        at = &files[*at - 1].next;
    *at = f->next;
    file_renew(f, 0);
    file_path_free(f);
    if (f->dirty)
        munmap(f->dirty, (size_t)f->capdirty * sizeof *f->dirty);
    if (f->old)
        munmap(f->old, f->capold * sizeof *f->old);
    if (f->relit)
        munmap(f->relit, f->caprelit * sizeof *f->relit);
    memset(f, 0, sizeof *f); /* not used */
    if ((size_t)(f - files) < files_free)
        files_free = (size_t)(f - files);
}

/* A new record for the inode (dev, ino), which has none: the first one a dropped file left, else one more (a long run makes
 * and removes far more files than MAX_FILES, and a table that only grew stopped tracking every file made after it was full: a
 * power loss then undid nothing of them). More live files than records end the process for the same reason: never
 * "nothing to undo". */
static file *file_new(dev_t dev, ino_t ino, const char *path)
{
    while (files_free < nfiles && files[files_free].used)
        files_free++;
    if (files_free == nfiles) {
        if (nfiles >= max_files) {
            fprintf(stderr, "crashfs: more than %zu files are tracked: no power loss can be judged now\n", max_files);
            abort();
        }
        nfiles++;
    }
    file *f = &files[files_free++];
    memset(f, 0, sizeof *f);
    f->used = true;
    f->dev = dev;
    f->ino = ino;
    f->pcls = -1;
    file_path_set(f, path);
    unsigned *head = &file_tab[inode_hash(dev, ino) % FILE_TAB];
    f->next = *head;
    *head = (unsigned)(f - files) + 1;
    return f;
}

/* The record of the file at `path`, found by its inode, made if there is none. create_new: the caller just created the
 * file, so a record with its inode is a dead file's (the inode was reused) and starts afresh. */
static file *file_get(const char *path, bool create_new)
{
    struct stat st;
    if (stat(path, &st) != 0)
        return NULL;
    file *f = file_find(st.st_dev, st.st_ino);
    if (f) {
        file_path_set(f, path);
        if (create_new)
            file_renew(f, 0);
        return f;
    }
    if (!S_ISREG(st.st_mode))
        return NULL;
    f = file_new(st.st_dev, st.st_ino, path);
    f->durable = create_new ? 0 : st.st_size; /* files from before we started are durable */
    return f;
}

struct stale_file {
    file *f;
    bool done;
};

struct inode_scan {
    struct stale_file *stale;
    size_t *tab;
    size_t mask;
    size_t remaining;
};

static struct stale_file *inode_scan_find(struct inode_scan *sc, dev_t dev, ino_t ino)
{
    size_t slot = inode_hash(dev, ino) & sc->mask;
    while (sc->tab[slot] != SIZE_MAX) {
        struct stale_file *sf = &sc->stale[sc->tab[slot]];
        if (sf->f->dev == dev && sf->f->ino == ino)
            return sf;
        slot = (slot + 1) & sc->mask;
    }
    return NULL;
}

static void scan_inodes_dir(char *path, size_t len, struct inode_scan *sc, int depth)
{
    if (depth > 32 || sc->remaining == 0)
        return;
    DIR *d = opendir(path);
    if (!d)
        return;
    struct dirent *e;
    while (sc->remaining > 0 && (e = readdir(d)) != NULL) {
        if (!strcmp(e->d_name, ".") || !strcmp(e->d_name, ".."))
            continue;
        if (!strncmp(e->d_name, ".crashfs_tsave_", 15) || !strncmp(e->d_name, ".crashfs_saved_", 15))
            continue;
        size_t dlen = strlen(e->d_name);
        size_t nlen;
        if (len == 1 && path[0] == '/') {
            if (1 + dlen >= PATH_MAX)
                continue;
            memcpy(path + 1, e->d_name, dlen + 1);
            nlen = 1 + dlen;
        } else {
            if (len + 1 + dlen >= PATH_MAX)
                continue;
            path[len] = '/';
            memcpy(path + len + 1, e->d_name, dlen + 1);
            nlen = len + 1 + dlen;
        }
        struct stat st;
        if (lstat(path, &st) == 0) {
            if (S_ISREG(st.st_mode)) {
                struct stale_file *sf = inode_scan_find(sc, st.st_dev, st.st_ino);
                if (sf && !sf->done) {
                    file_path_set(sf->f, path);
                    sf->done = true;
                    sc->remaining--;
                }
            } else if (S_ISDIR(st.st_mode)) {
                scan_inodes_dir(path, nlen, sc, depth + 1);
            }
        }
        path[len] = '\0';
    }
    real_closedir(d);
}

static bool file_path_stat(const file *f, struct stat *st)
{
    return f->path[0] && stat(f->path, st) == 0 && st->st_dev == f->dev && st->st_ino == f->ino;
}

/* Refreshes f->path for every tracked file whose recorded path no longer matches (f->dev, f->ino)
 * in at most one pass over open tracked descriptors and at most one walk of $CRASHFS_ROOT. */
static void relocate_stale_files(bool only_tsave, bool skip_lying)
{
    size_t nstale = 0;
    for (size_t i = 0; i < nfiles; i++) {
        file *f = &files[i];
        struct stat st;
        if (!f->used || (only_tsave && !f->tsave) || (skip_lying && f->lying) || file_path_stat(f, &st))
            continue;
        nstale++;
    }
    if (nstale == 0)
        return;
    size_t cap = 16;
    while (cap < nstale * 2)
        cap <<= 1;
    struct stale_file *stale = malloc(nstale * sizeof *stale);
    size_t *tab = malloc(cap * sizeof *tab);
    if (!stale || !tab) {
        free(stale);
        free(tab);
        return;
    }
    for (size_t i = 0; i < cap; i++)
        tab[i] = SIZE_MAX;
    struct inode_scan sc = {stale, tab, cap - 1, 0};
    for (size_t i = 0; i < nfiles && sc.remaining < nstale; i++) {
        file *f = &files[i];
        struct stat st;
        if (!f->used || (only_tsave && !f->tsave) || (skip_lying && f->lying) || file_path_stat(f, &st))
            continue;
        size_t idx = sc.remaining++;
        stale[idx].f = f;
        stale[idx].done = false;
        size_t slot = inode_hash(f->dev, f->ino) & sc.mask;
        while (tab[slot] != SIZE_MAX)
            slot = (slot + 1) & sc.mask;
        tab[slot] = idx;
    }
    for (int fd = 0; fd < max_fd && sc.remaining > 0; fd++) {
        if (!fdpath[fd])
            continue;
        struct stale_file *sf = inode_scan_find(&sc, fddev[fd], fdino[fd]);
        if (!sf || sf->done)
            continue;
        struct stat st;
        if (fstat(fd, &st) != 0 || st.st_dev != sf->f->dev || st.st_ino != sf->f->ino)
            continue;
        if (st.st_nlink == 0) {
            sf->done = true;
            sc.remaining--;
            continue;
        }
        if (stat(fdpath[fd], &st) == 0 && st.st_dev == sf->f->dev && st.st_ino == sf->f->ino) {
            file_path_set(sf->f, fdpath[fd]);
            sf->done = true;
            sc.remaining--;
        }
    }
    if (sc.remaining > 0) {
        static char scan_path[PATH_MAX];
        memcpy(scan_path, root, rootlen + 1);
        scan_inodes_dir(scan_path, rootlen, &sc, 0);
    }
    free(tab);
    free(stale);
}

/* The file behind a tracked descriptor, found by the identity of its inode: the name the descriptor was opened under may have been
 * renamed since (the descriptor's file is then the renamed one), or may name another file now (a new file made at the old name).
 * Round 13 (VERIFY12): a sync or write through such a descriptor went to the record of whatever the old name said, so an fsync never
 * raised the renamed file's durable size and a power loss cut fsynced bytes. A file that has no record yet (made before the shim was
 * loaded, or opened by a path the shim did not see) gets one, durable as it is. */
static file *file_of_fd(int fd)
{
    struct stat st;
    if (fstat(fd, &st) != 0 || !S_ISREG(st.st_mode))
        return NULL;
    file *f = file_find(st.st_dev, st.st_ino);
    if (f)
        return f;
    f = file_new(st.st_dev, st.st_ino, fdpath[fd] ? fdpath[fd] : "");
    f->durable = st.st_size;
    return f;
}

/* Zero mode: a region of a durable file that was rewritten or cut, joined to the last one when they touch (never a region that nobody wrote). */
static void dirty_add(file *f, off_t off, off_t len)
{
    if (len <= 0)
        return;
    if (f->ndirty > 0) {
        struct dirty_ext *l = &f->dirty[f->ndirty - 1];
        if (off <= l->off + l->len && off + len >= l->off) {
            off_t lo = off < l->off ? off : l->off, hi = off + len > l->off + l->len ? off + len : l->off + l->len;
            l->off = lo;
            l->len = hi - lo;
            return;
        }
    }
    if (f->ndirty == f->capdirty) {
        int cap = f->capdirty ? 2 * f->capdirty : 16;
        struct dirty_ext *d = regrow(f->dirty, (size_t)f->capdirty * sizeof *d, (size_t)cap * sizeof *d);
        if (!d) { /* no room: the region is not remembered, so it keeps its new bytes (the disk may have kept them too) */
            return;
        }
        f->dirty = d;
        f->capdirty = cap;
    }
    f->dirty[f->ndirty].off = off;
    f->dirty[f->ndirty].len = len;
    f->ndirty++;
}

/* The bytes [off, off + n) of the file behind `fd`, read through a descriptor crashfs opens itself: the caller's may be
 * write-only (tsdb opens CLASSES O_WRONLY), and a failed pread there once left zeros that tear_file wrote back over
 * synced records. False when they cannot be read in full: the caller keeps nothing, never bytes it made up. */
static bool read_through(int fd, const char *path, void *buf, size_t n, off_t off)
{
    char self[64];
    snprintf(self, sizeof self, "/proc/self/fd/%d", fd);
    int rfd = real_open(self, O_RDONLY | O_CLOEXEC, 0);
    if (rfd < 0 && path[0]) { /* no /proc: the file's path, if it is still the same inode */
        struct stat a, b;
        rfd = real_open(path, O_RDONLY | O_CLOEXEC, 0);
        if (rfd >= 0 && (fstat(rfd, &a) != 0 || fstat(fd, &b) != 0 || a.st_ino != b.st_ino || a.st_dev != b.st_dev)) {
            real_close(rfd);
            rfd = -1;
        }
    }
    if (rfd < 0)
        return false;
    size_t got = 0;
    while (got < n) {
        ssize_t r = real_pread(rfd, (char *)buf + got, n - got, off + (off_t)got);
        if (r < 0 && errno == EINTR)
            continue;
        if (r <= 0)
            break;
        got += (size_t)r;
    }
    real_close(rfd);
    return got == n;
}

/* CRASHFS_TEAR: keeps the durable content of the sectors in [off, end) that
 * are about to change, once per sync, so a power loss can bring them back. */
static void keep_old(file *f, int fd, off_t off, off_t end)
{
    if (!tear && rewrite_zero)
        return;
    if (end > f->durable)
        end = f->durable;
    for (off_t s = off / SECTOR * SECTOR; s < end; s += SECTOR) {
        bool have = false;
        for (size_t i = 0; i < f->nold && !have; i++)
            have = f->old[i].off == s;
        if (have)
            continue;
        unsigned char data[SECTOR];
        off_t len = f->durable - s < SECTOR ? f->durable - s : SECTOR; /* the durable bytes of the sector */
        memset(data, 0, sizeof data);
        if (!read_through(fd, f->path, data, (size_t)len, s))
            continue; /* not kept: a sector of made-up bytes is a loss no disk has */
        if (f->nold == f->capold) {
            size_t cap = f->capold ? 2 * f->capold : 16;
            struct old_sector *o = regrow(f->old, f->capold * sizeof *o, cap * sizeof *o);
            if (!o)
                return;
            f->old = o;
            f->capold = cap;
        }
        struct old_sector *o = &f->old[f->nold++];
        o->off = s;
        memcpy(o->data, data, SECTOR);
    }
}

static struct old_sector *old_find(file *f, off_t s)
{
    for (size_t i = 0; i < f->nold; i++)
        if (f->old[i].off == s)
            return &f->old[i];
    return NULL;
}

static struct old_sector *old_new(file *f, off_t s)
{
    if (f->nold == f->capold) {
        size_t cap = f->capold ? 2 * f->capold : 16;
        struct old_sector *o = regrow(f->old, f->capold * sizeof *o, cap * sizeof *o);
        if (!o) { /* the hole would be forgotten: never "nothing to undo" */
            fprintf(stderr, "crashfs: no memory for a lost sector: no power loss can be judged now\n");
            abort();
        }
        f->old = o;
        f->capold = cap;
    }
    struct old_sector *o = &f->old[f->nold++];
    o->off = s;
    memset(o->data, 0, SECTOR);
    return o;
}

#define LIE_PAGE 4096
static bool relit_has(const file *f, off_t page)
{
    for (size_t i = 0; i < f->nrelit; i++)
        if (f->relit[i] == page)
            return true;
    return false;
}

/* CRASHFS_LIE=pages: [off, off + n) of the lying file `f` was written: its pages are dirty again and the next sync writes them. */
static void relit_note(file *f, off_t off, off_t n)
{
    if (!lie_pages || !f || !f->lying || n <= 0)
        return;
    for (off_t p = off / LIE_PAGE; p <= (off + n - 1) / LIE_PAGE; p++) {
        if (relit_has(f, p))
            continue;
        if (f->nrelit == f->caprelit) {
            size_t cap = f->caprelit ? 2 * f->caprelit : 64;
            off_t *q = regrow(f->relit, f->caprelit * sizeof *q, cap * sizeof *q);
            if (!q)
                return; /* not remembered: the page stays lost, the harsher side */
            f->relit = q;
            f->caprelit = cap;
        }
        f->relit[f->nrelit++] = p;
    }
}

/* A sync of the lying file `f`, now `size` bytes long: the pages written since the error reach the disk whole (what an earlier life
 * put into them and lost is healed with them), everything else stays as the disk has it: a hole of zeros where it never got there. */
static void relit_sync(file *f, int fd, off_t size)
{
    if (!lie_pages || !f->nrelit)
        return;
    off_t end = f->durable;
    for (size_t i = 0; i < f->nrelit; i++) {
        off_t e = (f->relit[i] + 1) * LIE_PAGE;
        e = e < size ? e : size;
        end = e > end ? e : end;
    }
    for (off_t s = f->durable / SECTOR * SECTOR; s < end; s += SECTOR) {
        if (relit_has(f, s / LIE_PAGE) || old_find(f, s))
            continue;
        struct old_sector *o = old_new(f, s);
        if (s < f->durable && !read_through(fd, f->path, o->data, (size_t)(f->durable - s), s))
            memset(o->data, 0, SECTOR);
    }
    size_t n = 0;
    for (size_t i = 0; i < f->nold; i++)
        if (!relit_has(f, f->old[i].off / LIE_PAGE))
            f->old[n++] = f->old[i];
    f->nold = n;
    f->durable = end;
    f->nrelit = 0;
}

/* A path inside directory `from` (not `from` itself) moved to the same place under `to`. */
static void rekey(char *p, const char *from, const char *to)
{
    size_t n = strlen(from);
    char t[PATH_MAX];
    if (n && !strncmp(p, from, n) && p[n] == '/' && snprintf(t, sizeof t, "%s%s", to, p + n) < (int)sizeof t)
        memcpy(p, t, strlen(t) + 1);
}

/* Path p, recorded by operation i, under the name it has now: moved by every directory rename after operation i
 * that is in effect (while running, all of them; during a power loss, those not undone). Operations record the
 * names they saw; a directory renamed later (a database built beside its name, then renamed to it) moves them. */
static void op_now(size_t i, const char *p, char *out)
{
    char t[PATH_MAX];
    snprintf(t, sizeof t, "%s", p);
    /* the rename of a file moves no recorded path (nothing lies inside it): a long run has ten thousands of those
     * and a directory fsync asks for every pending operation, so only directory renames are walked (rv-harn: a
     * soak's fsync of a directory took seconds under the lock and every other thread of tsdbd waited for it) */
    for (size_t k = 0; k < ndren; k++) {
        size_t j = dren[k];
        if (j > i && !dops[j].undone)
            rekey(t, OP_A(&dops[j]), OP_B(&dops[j]));
    }
    memcpy(out, t, strlen(t) + 1);
}

static void compact_dops(void);

static size_t arena_put(const char *str) /* add_dirop has made the room */
{
    size_t n = strlen(str) + 1, off = arena_used;
    memcpy(arena + off, str, n);
    arena_used += n;
    return off;
}

static size_t add_dirop(op_kind k, const char *a, const char *b, const char *saved)
{
    char dir[PATH_MAX];
    dir_of(k == OP_RENAME ? b : a, dir);
    size_t need = strlen(a) + 1 + (b ? strlen(b) + 1 : 0) + (saved ? strlen(saved) + 1 : 0) + strlen(dir) + 1;
    if (ndops >= compact_at || ndops == MAX_OPS || arena_used + need > arena_max)
        compact_dops();
    /* never "nothing to undo": a power loss that undoes less than it promises proves nothing */
    if (ndops == MAX_OPS || arena_used + need > arena_max) {
        fprintf(stderr, "crashfs: %zu directory operations with %zu bytes of paths are kept for a power loss, no room "
                        "for more: no power loss can be judged now\n", ndops, arena_used);
        abort();
    }
    dirop *d = &dops[ndops++];
    memset(d, 0, sizeof *d);
    d->kind = k;
    d->a = arena_put(a);
    if (b)
        d->b = arena_put(b);
    if (saved)
        d->saved = arena_put(saved);
    d->dir = arena_put(dir);
    return ndops - 1;
}

/* A set of names, for compact_dops: which names are in it, and which directories have one of them inside. It is made in
 * mappings of its own, given back at the end: taken from the heap, the set's memory stayed in the heap of every thread that ever
 * came to compact (tsdbd has hundreds). */
struct name_ent {
    const char *s; /* its first len bytes */
    size_t len;
    bool name, inside;
};

#define NS_CHUNKS 64
#define NS_CHUNK ((size_t)1 << 22)
struct nameset {
    struct name_ent *e;
    size_t n, cap;
    size_t *tab; /* index + 1 into e, 0: empty; a power of two, at least 2 * cap */
    char *own[NS_CHUNKS]; /* names made here (ns_moved) */
    size_t nown, own_used;
    bool failed; /* out of memory: the set lacks names, nothing may be concluded from it */
};

static uint64_t ns_hash(const char *s, size_t len)
{
    uint64_t h = 0xcbf29ce484222325ull;
    for (size_t i = 0; i < len; i++)
        h = (h ^ (unsigned char)s[i]) * 0x100000001b3ull;
    return h ^ (h >> 32);
}

/* The entry of the first len bytes of s, or where it goes in the table. */
static struct name_ent *ns_find(const struct nameset *ns, const char *s, size_t len, size_t *slot)
{
    size_t mask = 2 * ns->cap - 1;
    for (size_t i = ns->cap ? ns_hash(s, len) & mask : 0; ns->cap; i = (i + 1) & mask) {
        *slot = i;
        if (!ns->tab[i])
            return NULL;
        struct name_ent *e = &ns->e[ns->tab[i] - 1];
        if (e->len == len && !memcmp(e->s, s, len))
            return e;
    }
    return NULL;
}

static struct name_ent *ns_get(struct nameset *ns, const char *s, size_t len)
{
    size_t slot = 0;
    struct name_ent *e = ns_find(ns, s, len, &slot);
    if (e || ns->failed)
        return e;
    if (ns->n == ns->cap) {
        size_t cap = ns->cap ? 2 * ns->cap : 1024;
        size_t *nt = zeroed(2 * cap * sizeof *nt);
        struct name_ent *ne = nt ? regrow(ns->e, ns->cap * sizeof *ne, cap * sizeof *ne) : NULL;
        if (!ne) {
            if (nt)
                munmap(nt, 2 * cap * sizeof *nt);
            ns->failed = true;
            return NULL;
        }
        if (ns->tab)
            munmap(ns->tab, 2 * ns->cap * sizeof *nt);
        ns->e = ne;
        ns->tab = nt;
        ns->cap = cap;
        for (size_t i = 0; i < ns->n; i++) {
            ns_find(ns, ns->e[i].s, ns->e[i].len, &slot);
            ns->tab[slot] = i + 1;
        }
        ns_find(ns, s, len, &slot);
    }
    ns->e[ns->n] = (struct name_ent){s, len, false, false};
    ns->tab[slot] = ++ns->n;
    return &ns->e[ns->n - 1];
}

/* s stays where it is while the set is used. */
static void ns_add(struct nameset *ns, const char *s)
{
    size_t len = strlen(s);
    struct name_ent *e = len ? ns_get(ns, s, len) : NULL;
    if (!e || e->name)
        return;
    e->name = true;
    while (len-- > 1)
        if (s[len] == '/') {
            e = ns_get(ns, s, len);
            if (!e || e->inside)
                return; /* the directories above it are marked too */
            e->inside = true;
        }
}

/* A rename of `from` to `to` was made: what the set's names may be called after it, in addition to what they were (a
 * rename that is not durable may or may not be in effect when the power is lost). */
static void ns_moved(struct nameset *ns, const char *from, const char *to)
{
    size_t slot = 0, flen = strlen(from), n = ns->n;
    const struct name_ent *f = ns_find(ns, from, flen, &slot);
    if (!f)
        return;
    bool inside = f->inside;
    if (f->name)
        ns_add(ns, to);
    for (size_t i = 0; inside && i < n && !ns->failed; i++) {
        struct name_ent e = ns->e[i];
        if (!e.name || e.len <= flen || e.s[flen] != '/' || memcmp(e.s, from, flen) != 0)
            continue;
        char t[PATH_MAX];
        if (snprintf(t, sizeof t, "%s%.*s", to, (int)(e.len - flen), e.s + flen) >= (int)sizeof t)
            continue; /* rekey leaves such a path alone */
        size_t tlen = strlen(t);
        const struct name_ent *have = ns_find(ns, t, tlen, &slot);
        if (have && have->name)
            continue;
        if (ns->nown == 0 || ns->own_used + tlen + 1 > NS_CHUNK) {
            char *c = ns->nown < NS_CHUNKS ? zeroed(NS_CHUNK) : NULL;
            if (!c) {
                ns->failed = true;
                return;
            }
            ns->own[ns->nown++] = c;
            ns->own_used = 0;
        }
        char *c = ns->own[ns->nown - 1] + ns->own_used;
        memcpy(c, t, tlen + 1);
        ns->own_used += tlen + 1;
        ns_add(ns, c);
    }
}

static void ns_free(struct nameset *ns)
{
    for (size_t i = 0; i < ns->nown; i++)
        munmap(ns->own[i], NS_CHUNK);
    if (ns->cap) {
        munmap(ns->e, ns->cap * sizeof *ns->e);
        munmap(ns->tab, 2 * ns->cap * sizeof *ns->tab);
    }
}

static bool mut(const char *name) { return !strcmp(mutant, name); }

/* The done operation d (index i) may still be asked for by a power loss (the argument is at compact_dops). `live` has every
 * name that an operation before it which is not durable saw, under every name a rename in between may have given it. */
static bool dop_needed(const dirop *d, size_t i, const struct nameset *live, file *const *tsaved, size_t ntsaved)
{
    if (d->kind != OP_RENAME)
        return false;
    size_t slot = 0;
    const struct name_ent *e = ns_find(live, OP_A(d), strlen(OP_A(d)), &slot);
    if (e && e->inside && (d->isdir || tear) && !mut("dropdir"))
        return true;
    if (e && e->name && tear && !mut("dropfile"))
        return true;
    for (size_t k = 0; tear && k < ntsaved && !mut("droptsave"); k++)
        if (i >= tsaved[k]->tsave_ndops && d->ino == tsaved[k]->ino && d->dev == tsaved[k]->dev)
            return true;
    return false;
}

/* Gives back the operations no power loss can ask for any more, so that a process that runs for days keeps as many as are
 * not durable, not as many as it ever made. Which ones those are is the whole worth of the shim, so the argument:
 *
 * An operation that is not done stays, whatever it is. A done one is never undone, and its kept-aside file went when it
 * became durable (drop_saved_op), so rollback() passes over it, and it counts only by what it says about other records.
 * A CREATE, MKDIR, LINK, UNLINK or RMDIR says nothing (op_now, tear_dirops and tsave_carried look at RENAMEs only). A done
 * RENAME a -> b is looked at in three places:
 *  1. op_now(i): it moves the paths that an earlier operation i, not durable, recorded: those INSIDE a, so only where a is a
 *     directory (dren). The paths of i that are asked for are its a, its b, its directory and its kept-aside file; the last
 *     two lie inside a directory exactly where a or b of i does.
 *  2. tear_dirops, with CRASHFS_TEAR only: it renames the names cut by an earlier operation that is undone: a itself, and
 *     those inside a. The names cut are the a and b of operations that are not durable.
 *  3. tsave_carried, with CRASHFS_TEAR only: it carried the truncation of the file it moved, when that came before it and is
 *     not yet durable (the file has a tsave, with tsave_ndops at or below the rename).
 * In 1 and 2 the earlier name may have been moved by the renames in between (a -> b -> c: an undone create of a is cut as a,
 * then as b, then as c; a directory's contents likewise), each of them in effect or not as the draws go. So the names are
 * followed through them: `live` is the set of all names that the not durable operations before this one saw, and of every
 * name that a rename in between may have given them, the old name staying beside the new one. A RENAME whose a is not in the
 * set and has none of it inside changes no path in 1 and no cut in 2, whatever the draws. An operation only ever turns from
 * not durable to done, so the set for a given RENAME only shrinks: what is dropped now would not be needed later. The names
 * of operations after it do not matter (1 and 2 look forward from the older one).
 * So a file whose directory is never synced (PROBE of a disk: its operation is not durable for as long as the server runs)
 * holds back the renames of that name and no others. Every done rename after it used to stay, and the servers of a soak grew
 * for that reason.
 *
 * Without memory for the set nothing is retired. tests/test_crashfs.c `differential` compares this with a shim that retires
 * nothing over random sequences, and plants the mutants named here.
 *
 * The paths are moved down in the arena in operation order (they were put in that order), and the pages above the end are
 * given back. */
static void compact_dops(void)
{
    if (compact_fixed == 0)
        return;
    size_t ntsaved = 0, n = 0;
    for (size_t i = 0; i < nfiles; i++)
        ntsaved += files[i].used && files[i].tsave;
    /* the new index of each old operation (what is kept before it), the files with a tsave, what is kept */
    const size_t tmp_size = (ndops + 1) * sizeof(size_t) + (ntsaved + 1) * sizeof(file *) + ndops + 1;
    char *tmp = zeroed(tmp_size);
    if (!tmp)
        return;
    size_t *map = (size_t *)(void *)tmp;
    file **tsaved = (file **)(void *)(map + ndops + 1);
    bool *keep = (bool *)(tsaved + ntsaved + 1);
    for (size_t i = 0; i < nfiles; i++)
        if (files[i].used && files[i].tsave)
            tsaved[n++] = &files[i];
    struct nameset live = {0};
    bool ok = true;
    for (size_t i = 0; ok && i < ndops; i++) {
        const dirop *d = &dops[i];
        keep[i] = (!d->done && !(mut("droplive") && d->kind == OP_UNLINK)) || dop_needed(d, i, &live, tsaved, ntsaved);
        if (keep[i] && d->kind == OP_RENAME && !mut("nochain"))
            ns_moved(&live, OP_A(d), OP_B(d));
        if (!d->done) {
            ns_add(&live, OP_A(d));
            ns_add(&live, OP_B(d));
        }
        ok = !live.failed;
    }
    ns_free(&live);
    if (!ok) {
        munmap(tmp, tmp_size);
        return;
    }
    size_t w = 0, aw = 8;
    for (size_t i = 0; i < ndops; i++) {
        map[i] = w;
        if (!keep[i])
            continue;
        dirop moved = dops[i];
        size_t *src[4] = {&moved.a, &moved.b, &moved.saved, &moved.dir};
        for (int k = 0; k < 4; k++)
            if (*src[k]) {
                size_t len = strlen(arena + *src[k]) + 1;
                memmove(arena + aw, arena + *src[k], len);
                *src[k] = aw;
                aw += len;
            }
        dops[w++] = moved;
    }
    map[ndops] = w;
    for (size_t i = 0; i < nfiles; i++)
        if (files[i].used && files[i].tsave)
            files[i].tsave_ndops = map[files[i].tsave_ndops <= ndops ? files[i].tsave_ndops : ndops];
    size_t nd = 0;
    for (size_t k = 0; k < ndren; k++) {
        size_t j = dren[k];
        if (map[j + 1] > map[j]) /* kept */
            dren[nd++] = map[j];
    }
    ndren = nd;
    munmap(tmp, tmp_size);
    size_t oldw = ndops, olda = arena_used;
    ndops = w;
    arena_used = aw;
    if (compact_fixed < 0)
        compact_at = 2 * ndops > COMPACT_MIN ? 2 * ndops : COMPACT_MIN;
    size_t pg = (size_t)sysconf(_SC_PAGESIZE);
    size_t lo = (aw + pg - 1) / pg * pg, hi = olda / pg * pg;
    if (hi > lo)
        madvise(arena + lo, hi - lo, MADV_DONTNEED);
    lo = (w * sizeof *dops + pg - 1) / pg * pg;
    hi = oldw * sizeof *dops / pg * pg;
    if (hi > lo)
        madvise((char *)dops + lo, hi - lo, MADV_DONTNEED);
}

/* Moves an existing file aside so that undoing can bring it back. */
static bool keep_aside(const char *path, char *saved)
{
    struct stat st;
    if (lstat(path, &st) != 0 || S_ISDIR(st.st_mode)) /* unlink of a directory fails (EISDIR): nothing is kept aside, the real call fails */
        return false;
    char dir[PATH_MAX];
    dir_of(path, dir);
    snprintf(saved, PATH_MAX, "%s/.crashfs_saved_%d_%u", dir, (int)getpid(), saved_counter++);
    return real_rename(path, saved) == 0;
}

/* Moves an empty directory aside so an unsynced rmdir / unlinkat(..., AT_REMOVEDIR) can roll back. */
static bool keep_dir_aside(const char *path, char *saved)
{
    if (!strcmp(path, root))
        return false;
    const char *slash = strrchr(path, '/');
    const char *base = slash ? slash + 1 : path;
    if (!strcmp(base, ".") || !strcmp(base, ".."))
        return false;
    struct stat st;
    if (lstat(path, &st) != 0 || !S_ISDIR(st.st_mode))
        return false;
    DIR *d = opendir(path);
    if (!d)
        return false;
    bool empty = true;
    struct dirent *e;
    for (;;) {
        errno = 0;
        e = readdir(d);
        if (!e) {
            if (errno != 0)
                empty = false;
            break;
        }
        if (strcmp(e->d_name, ".") != 0 && strcmp(e->d_name, "..") != 0) {
            empty = false;
            break;
        }
    }
    real_closedir(d);
    if (!empty)
        return false;
    char dir[PATH_MAX];
    dir_of(path, dir);
    int n = snprintf(saved, PATH_MAX, "%s/.crashfs_saved_%d_%u", dir, (int)getpid(), saved_counter++);
    if (n < 0 || n >= PATH_MAX)
        return false;
    return real_rename(path, saved) == 0;
}

/* open(O_TRUNC) of a durable file (round 14; VERIFY13 finding 2). The file stays the same file (its name and its inode: a
 * descriptor, a hard link or a mapping that another party holds sees what a truncation does, never a new file). What it holds
 * from then on is new content, none of it durable until the file is synced: an fsync of the descriptor makes the truncation and
 * what was written after it durable (on ext4 and every journalling file system the truncation commits with the data's size at
 * that sync), and so does a sync of its directory or of the file system (the transaction that carries the truncation commits).
 * Until then a power loss may leave the truncation undone: the old content is back as it was durable (a copy, kept in the root
 * directory, made at the truncation: the durable prefix with the rewritten sectors put back, or zeroed in the harsher mode). With
 * CRASHFS_TEAR the new content may instead be what the loss leaves (a prefix of it, an empty file), as for any unsynced data.
 * Never an older state than the last sync, never a mix of old and new bytes that no disk leaves in the plain modes. An open(O_TRUNC) that
 * fails truncated nothing (the state before it is put back), and with CRASHFS_TEAR a rename of the file that survives after the truncation takes
 * the truncation with it (the metadata operations of a journalled file system commit in order). Known gap: only the file's last rename is
 * looked at; a chain of renames (tmp to a, a to b) with the first kept and the last not may bring the old content back. No tsdb path does it
 * (every tmp is fsynced before its rename). */
static unsigned tsave_counter;
static void tsave_name(unsigned id, char *out)
{
    snprintf(out, PATH_MAX, "%s/.crashfs_tsave_%d_%u", root, (int)getpid(), id);
}

static void tsave_drop(file *f)
{
    if (f->tsave) {
        char sv[PATH_MAX];
        tsave_name(f->tsave, sv);
        real_unlink(sv);
        f->tsave = 0;
    }
}

/* A copy of what a power loss now leaves of `f` (read through `path`), at the saved name; its length, or -1. */
static off_t tsave_make(file *f, const char *path, const char *sv)
{
    int rfd = real_open(path, O_RDONLY | O_CLOEXEC, 0);
    if (rfd < 0)
        return -1;
    int wfd = real_open(sv, O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0600);
    if (wfd < 0) {
        real_close(rfd);
        return -1;
    }
    static char buf[1 << 16]; /* under the lock */
    off_t at = 0;
    bool ok = true;
    while (ok && at < f->durable) {
        size_t want = (size_t)(f->durable - at < (off_t)sizeof buf ? f->durable - at : (off_t)sizeof buf);
        ssize_t r = real_pread(rfd, buf, want, at);
        if (r < 0 && errno == EINTR)
            continue;
        if (r <= 0)
            break; /* the file is shorter than its durable size (an unsynced cut): the old sectors below put back what they can */
        ssize_t w = real_pwrite(wfd, buf, (size_t)r, at);
        ok = w == r;
        at += r;
    }
    off_t len = at;
    if (ok && !rewrite_zero) {
        for (size_t i = 0; i < f->nold; i++) {
            struct old_sector *o = &f->old[i];
            off_t l = f->durable - o->off < SECTOR ? f->durable - o->off : SECTOR;
            if (l > 0 && real_pwrite(wfd, o->data, (size_t)l, o->off) == l && o->off + l > len)
                len = o->off + l;
        }
    }
    for (int k = 0; ok && rewrite_zero && k < f->ndirty; k++) {
        off_t end = f->dirty[k].off + f->dirty[k].len;
        if (end > len)
            end = len;
        static const char zeros[4096];
        for (off_t o = f->dirty[k].off; o < end; o += (off_t)sizeof zeros)
            if (real_pwrite(wfd, zeros, (size_t)(end - o < (off_t)sizeof zeros ? end - o : (off_t)sizeof zeros), o) < 0)
                break;
    }
    if (len > f->durable)
        len = f->durable;
    if (ok && real_ftruncate(wfd, len) != 0)
        ok = false;
    real_close(rfd);
    real_close(wfd);
    if (!ok)
        real_unlink(sv);
    return ok ? len : -1;
}

/* open(O_TRUNC) of `f`: keeps the durable image aside, and the file's content is new from here on. */
static void tsave_trunc(file *f, const char *path)
{
    if (f->durable > 0 && !f->tsave) {
        char sv[PATH_MAX];
        unsigned id = ++tsave_counter;
        tsave_name(id, sv);
        off_t len = tsave_make(f, path, sv);
        if (len >= 0) {
            f->tsave = id;
            f->tsave_len = len;
            f->tsave_ndops = ndops;
        }
    }
    f->durable = 0;
    f->ndirty = 0;
    f->nold = 0;
}

/* The power loss brings the old content back into the file behind `fd`. */
static void tsave_restore(file *f, int fd)
{
    char sv[PATH_MAX];
    tsave_name(f->tsave, sv);
    int rfd = real_open(sv, O_RDONLY | O_CLOEXEC, 0);
    if (rfd < 0)
        return;
    static char buf[1 << 16]; /* under the lock */
    off_t at = 0;
    while (at < f->tsave_len) {
        ssize_t r = real_pread(rfd, buf, (size_t)(f->tsave_len - at < (off_t)sizeof buf ? f->tsave_len - at : (off_t)sizeof buf), at);
        if (r < 0 && errno == EINTR)
            continue;
        if (r <= 0 || real_pwrite(fd, buf, (size_t)r, at) != r)
            break;
        at += r;
    }
    if (at == f->tsave_len && real_ftruncate(fd, f->tsave_len) != 0) {
    }
    real_close(rfd);
}

/* ---------------------------------------------------------- power loss */

static void rm_tree(const char *p)
{
    struct stat st;
    if (lstat(p, &st) != 0)
        return;
    if (S_ISDIR(st.st_mode)) {
        DIR *d = opendir(p);
        struct dirent *e;
        while (d && (e = readdir(d))) {
            if (!strcmp(e->d_name, ".") || !strcmp(e->d_name, ".."))
                continue;
            char c[PATH_MAX * 2];
            snprintf(c, sizeof c, "%s/%s", p, e->d_name);
            rm_tree(c);
        }
        if (d)
            real_closedir(d);
        real_rmdir(p);
    } else {
        real_unlink(p);
    }
}

/* CRASHFS_TEAR: what a disk may keep of a file (see the header). */
static void tear_file(file *f, int fd, off_t size)
{
    /* sectors rewritten in place: old or new, each; past the current end
     * (an unsynced truncate) the old ones come back */
    for (size_t i = 0; i < f->nold; i++) {
        struct old_sector *o = &f->old[i];
        off_t len = f->durable - o->off < SECTOR ? f->durable - o->off : SECTOR;
        if (o->off + len > size || urand() < 0.5) {
            tear_old++;
            if (real_pwrite(fd, o->data, (size_t)len, o->off) < 0) {
            }
        }
    }
    if (size <= f->durable)
        return;
    off_t keep;
    off_t sector_end = (f->durable + SECTOR - 1) / SECTOR * SECTOR;
    if (f->durable % SECTOR && urand() < 0.25) {
        /* the sector holding the durable end was being written: garbage after that end */
        keep = sector_end < size ? sector_end : size;
        tear_garbage++;
        unsigned char junk[SECTOR];
        for (off_t k = 0; k < keep - f->durable; k++)
            junk[k] = (unsigned char)(urand() * 256);
        if (real_pwrite(fd, junk, (size_t)(keep - f->durable), f->durable) < 0) {
        }
    } else {
        /* cut at the durable end, at a sector boundary after it, or nowhere: one of them at random */
        off_t first = f->durable / SECTOR * SECTOR + SECTOR;
        off_t nb = first < size ? (size - 1 - first) / SECTOR + 1 : 0; /* boundaries strictly inside */
        off_t k = (off_t)(urand() * (double)(nb + 2));
        keep = k == 0 ? f->durable : k > nb ? size : first + (k - 1) * SECTOR;
        if (keep > f->durable)
            tear_prefix++;
    }
    if (keep < size && real_ftruncate(fd, keep) != 0) {
    }
}

/* CRASHFS_TEAR: names whose undone operations force later ones on them (or inside them) to be undone too. */
static bool name_cut(char **cut, size_t ncut, const char *name)
{
    if (!name[0])
        return false;
    for (size_t i = 0; i < ncut; i++) {
        size_t n = strlen(cut[i]);
        if (!strncmp(cut[i], name, n) && (name[n] == '\0' || name[n] == '/'))
            return true;
    }
    return false;
}

static bool name_inside_cut(char **cut, size_t ncut, const char *dir)
{
    size_t n = strlen(dir);
    if (!n)
        return false;
    for (size_t i = 0; i < ncut; i++) {
        if (!strncmp(dir, cut[i], n) && cut[i][n] == '/')
            return true;
    }
    return false;
}

static void rekey_cut(char **cut, size_t ncut, const char *from, const char *to)
{
    for (size_t k = 0; k < ncut; k++) {
        char tmp[PATH_MAX];
        if (!strcmp(cut[k], from)) {
            snprintf(tmp, sizeof tmp, "%s", to);
        } else {
            snprintf(tmp, sizeof tmp, "%s", cut[k]);
            rekey(tmp, from, to);
        }
        if (strcmp(tmp, cut[k]) != 0) {
            char *r = strdup(tmp);
            if (r) {
                free(cut[k]);
                cut[k] = r;
            }
        }
    }
}

static void tear_dirops(void)
{
    char **cut = malloc((2 * ndops + 1) * sizeof *cut);
    size_t ncut = 0;
    if (!cut)
        return;
    /* oldest first: each not durable op is kept at random (or all but the chosen one), unless an earlier one on its names
     * was undone (including the source of an undone link, or an entry inside a removed directory) */
    long nth = 0;
    for (size_t i = 0; i < ndops; i++) {
        dirop *d = &dops[i];
        if (d->done) {
            if (d->kind == OP_RENAME)
                rekey_cut(cut, ncut, OP_A(d), OP_B(d));
            continue;
        }
        char srcdir[PATH_MAX];
        dir_of(OP_A(d), srcdir);
        bool forced = name_cut(cut, ncut, OP_A(d)) || name_cut(cut, ncut, OP_B(d)) || name_cut(cut, ncut, srcdir) ||
                      name_cut(cut, ncut, OP_DIR(d)) || (d->kind == OP_RMDIR && name_inside_cut(cut, ncut, OP_A(d)));
        bool keep = undo_one >= 0 ? nth != undo_one : urand() < 0.5;
        nth++;
        if (!forced && keep) {
            d->done = true; /* reached the disk after all */
            tear_kept++;
            if (d->kind == OP_RENAME)
                rekey_cut(cut, ncut, OP_A(d), OP_B(d));
            continue;
        }
        char *ca = strdup(OP_A(d));
        if (ca)
            cut[ncut++] = ca;
        if (d->b) {
            char *cb = strdup(OP_B(d));
            if (cb)
                cut[ncut++] = cb;
        }
    }
    for (size_t k = 0; k < ncut; k++)
        free(cut[k]);
    free(cut);
    if (undo_count[0]) { /* raw calls: the lock is held and the shim's own open would track the file */
        char line[32];
        int n = snprintf(line, sizeof line, "%ld\n", nth);
        int fd = real_open(undo_count, O_WRONLY | O_CREAT | O_TRUNC, 0644);
        if (fd >= 0) {
            if (real_write(fd, line, (size_t)n) < 0) {
            }
            real_close(fd);
        }
    }
}

/* Rolls the tracked tree back to what was made durable. Called with the lock held. */
/* CRASHFS_TEAR: a rename of the file (after its O_TRUNC) that reached the disk took the truncation, which came before it, along: a journalled file system
 * commits its metadata operations in order, so the old content is not back in a file that was renamed over its target (round 15, VERIFY14: the
 * old tmp's content in the target). Only the file's last rename is looked at (its current name is the destination), and only
 * renames of this very file: one of another file to the same name, earlier, says nothing of the truncation (and compact_dops,
 * which cannot know the names a file will have, can tell by the inode which renames may still be asked for here). */
static bool tsave_carried(const file *f)
{
    for (size_t i = f->tsave_ndops; i < ndops; i++)
        if (dops[i].kind == OP_RENAME && dops[i].done && dops[i].dev == f->dev && dops[i].ino == f->ino &&
            !strcmp(OP_B(&dops[i]), f->path))
            return true;
    return false;
}

static void rollback(void)
{
    if (tear)
        tear_dirops(); /* the survivors among the directory operations are known before the files are cut back */
    /* file data first, by each file's current live path (relocating if a hard link was unlinked) */
    relocate_stale_files(false, false);
    for (size_t i = 0; i < nfiles; i++) {
        file *f = &files[i];
        struct stat st;
        if (!f->used || !file_path_stat(f, &st))
            continue;
        int fd = real_open(f->path, O_WRONLY);
        if (fd < 0)
            continue;
        if (f->tsave && (!tear || (!tsave_carried(f) && urand() < 0.5))) { /* the truncation was never synced: undone (with CRASHFS_TEAR, or the new content torn) */
            tsave_restore(f, fd);
            real_close(fd);
            continue;
        }
        if (tear) {
            tear_file(f, fd, st.st_size);
            real_close(fd);
            continue;
        }
        if (!rewrite_zero) { /* rewritten in place, never synced: the old bytes come back, not zeros */
            for (size_t i = 0; i < f->nold; i++) {
                struct old_sector *o = &f->old[i];
                off_t len = f->durable - o->off < SECTOR ? f->durable - o->off : SECTOR;
                if (len > 0 && real_pwrite(fd, o->data, (size_t)len, o->off) < 0)
                    break;
            }
        }
        for (int k = 0; rewrite_zero && k < f->ndirty; k++) { /* CRASHFS_REWRITE=zero: rewritten in place, never synced */
            off_t end = f->dirty[k].off + f->dirty[k].len;
            if (end > f->durable)
                end = f->durable;
            static const char zeros[4096];
            for (off_t o = f->dirty[k].off; o < end; o += (off_t)sizeof zeros) {
                size_t n = (size_t)(end - o < (off_t)sizeof zeros ? end - o : (off_t)sizeof zeros);
                if (real_pwrite(fd, zeros, n, o) < 0)
                    break;
            }
        }
        if (st.st_size > f->durable)
            real_ftruncate(fd, f->durable);
        real_close(fd);
    }
    /* then directory entries, newest first */
    for (size_t i = ndops; i-- > 0;) {
        dirop *d = &dops[i];
        if (d->done)
            continue;
        char ra[PATH_MAX], rb[PATH_MAX], rs[PATH_MAX];
        op_now(i, OP_A(d), ra);
        op_now(i, OP_B(d), rb);
        op_now(i, OP_SAVED(d), rs);
        d->undone = true;
        switch (d->kind) {
        case OP_CREATE:
        case OP_LINK:
            real_unlink(ra);
            break;
        case OP_MKDIR: rm_tree(ra); break;
        case OP_RENAME:
            real_rename(rb, ra);
            if (d->saved)
                real_rename(rs, rb);
            break;
        case OP_UNLINK:
        case OP_RMDIR:
            if (d->saved)
                real_rename(rs, ra);
            break;
        }
    }
    /* entries made durable that were kept aside: really gone now */
    for (size_t i = 0; i < ndops; i++)
        if (dops[i].done && dops[i].saved) {
            char snow[PATH_MAX];
            op_now(i, OP_SAVED(&dops[i]), snow);
            rm_tree(snow);
        }
    for (size_t i = 0; i < nfiles; i++)
        tsave_drop(&files[i]);
}

/* Async-signal-safe: raw syscalls, manual ASCII formatting, atomic once-guard so both on_bus() and power_loss() can
 * call it right before power_cut_exit() without risking duplicate lines or calling snprintf() from a signal handler.
 * Format: "<pid> <start_ns> <end_ns>\n" where start_ns is stamped before rollback() (when disk syncs stop) and
 * end_ns is stamped right before power_cut_exit() (when in-memory writes stop). */
static volatile int cut_logged;
static int64_t cut_start_ns;

static void append_i64(char *line, int *n, int64_t v)
{
    char digits[24];
    int nd = 0;
    if (v < 0) {
        line[(*n)++] = '-';
        uint64_t u = (uint64_t)(-(v + 1)) + 1ULL;
        do
            digits[nd++] = (char)('0' + (int)(u % 10));
        while ((u /= 10) > 0);
    } else {
        uint64_t u = (uint64_t)v;
        do
            digits[nd++] = (char)('0' + (int)(u % 10));
        while ((u /= 10) > 0);
    }
    while (nd > 0)
        line[(*n)++] = digits[--nd];
}

static void log_cut_time(void)
{
    if (!cut_file[0] || __atomic_exchange_n(&cut_logged, 1, __ATOMIC_ACQ_REL))
        return;
    int saved = errno;
    struct timespec cut_ts;
    if (clock_gettime(CLOCK_MONOTONIC, &cut_ts) != 0) {
        errno = saved;
        return;
    }
    int64_t end_ns = (int64_t)cut_ts.tv_sec * 1000000000LL + cut_ts.tv_nsec;
    int64_t start_ns = __atomic_load_n(&cut_start_ns, __ATOMIC_ACQUIRE);
    if (start_ns == 0 || start_ns > end_ns)
        start_ns = end_ns;
    char line[1024];
    int n = 0;
    long pid = (long)getpid();
    if (pid < 0)
        pid = 0;
    append_i64(line, &n, (int64_t)pid);
    line[n++] = ' ';
    append_i64(line, &n, start_ns);
    line[n++] = ' ';
    append_i64(line, &n, end_ns);
    if (__atomic_load_n(&cut_wal_ready, __ATOMIC_ACQUIRE)) {
        line[n++] = ' ';
        append_i64(line, &n, cut_e_prev_ns);
        size_t avail = sizeof line > (size_t)n + 32 ? (sizeof line - (size_t)n - 32) / 48 : 0;
        size_t fit = cut_nspans < avail ? cut_nspans : avail;
        line[n++] = ' ';
        append_i64(line, &n, (int64_t)fit);
        for (size_t i = cut_nspans - fit; i < cut_nspans && n + 48 < (int)sizeof line; i++) {
            line[n++] = ' ';
            append_i64(line, &n, cut_spans[i].s);
            line[n++] = ':';
            append_i64(line, &n, cut_spans[i].e);
        }
    }
    line[n++] = '\n';
    int cfd = (int)syscall(SYS_openat, AT_FDCWD, cut_file, O_WRONLY | O_CREAT | O_APPEND, 0644);
    if (cfd >= 0) {
        if (syscall(SYS_write, cfd, line, (size_t)n) < 0) {
        }
        syscall(SYS_close, cfd);
    }
    errno = saved;
}

/* A power cut stops the process at once without running sanitizer finalizers: _exit() is intercepted by ThreadSanitizer,
 * whose leak report on exit turns status 99 into 66 with halt_on_error=1 (as in server/crashpt.c). */
__attribute__((noreturn)) static void power_cut_exit(void)
{
#ifdef __linux__
    syscall(SYS_exit_group, 99);
#endif
    _exit(99);
}

/* A thread that reads a part it mapped, while the rollback cuts the file back, dies of SIGBUS before the thread that rolls back reaches
 * its _exit: the power went out under it, which is what a power loss is (the process is gone, status 99), not a crash of the server
 * (an honest run was failed "ended with status 0x87, not a power loss": a worker in part_open_as read a tmp part that the rollback had cut).
 * Any other SIGBUS keeps its default action. */
static void on_bus(int sig)
{
    if (power_losing) {
        log_cut_time();
        power_cut_exit();
    }
    signal(sig, SIG_DFL); /* the instruction faults again: the default action */
}

__attribute__((noreturn)) static void power_loss(void)
{
    struct timespec start_ts;
    int64_t start_ns = 0;
    if (clock_gettime(CLOCK_MONOTONIC, &start_ts) == 0) {
        start_ns = (int64_t)start_ts.tv_sec * 1000000000LL + start_ts.tv_nsec;
        __atomic_store_n(&cut_start_ns, start_ns ? start_ns : 1, __ATOMIC_RELAXED);
    }
    wal_cut_freeze_locked(start_ns);
    __atomic_store_n(&power_losing, 1, __ATOMIC_RELEASE);
    rollback();
    char msg[200];
    /* "requested by SIGUSR2": the harness (tests/jepsen/jepsen.c) pulled the plug; without it the loss was drawn by the
     * shim's own odds. The harness counts the first kind from this line, not from its own bookkeeping. */
    const char *by = usr2_seen ? " requested by SIGUSR2" : "";
    int n = tear ? snprintf(msg, sizeof msg,
                            "crashfs: power loss%s (torn: %u unsynced prefixes kept, %u garbage tails, %u old sectors "
                            "back, %u unsynced directory operations kept)\n",
                            by, tear_prefix, tear_garbage, tear_old, tear_kept)
                 : snprintf(msg, sizeof msg, "crashfs: power loss%s\n", by);
    if (real_write(2, msg, (size_t)n) < 0) {
    }
    /* Stamp right before power_cut_exit() (after rollback() and stderr write): with wal_sync_ms > 0, in-memory writes on other
     * threads do not touch files and can still reply while rollback() runs, so minimizing the gap before exit
     * keeps the timestamp tightly bounded by the actual process death. */
    log_cut_time();
    power_cut_exit();
}

/* ------------------------------------------------ what outlives a process (CRASHFS_STATE) */

struct state_head {
    char magic[8];
    int pid; /* of the copies tsave_name names */
    unsigned saved_counter, tsave_counter;
    uint64_t nfiles, ndops;
    char lying_dir[PATH_MAX];
};
struct state_file_rec {
    uint64_t dev, ino, npath, ndirty, nold, tsave_ndops;
    int64_t durable, tsave_len;
    unsigned tsave, lying;
};
struct state_op_rec {
    uint64_t dev, ino, na, nb, nsaved; /* the lengths with their NUL, 0: none */
    int kind, done, isdir;
};
#define STATE_MAGIC "CFSTATE1"

static void state_bad(const char *why)
{
    fprintf(stderr, "crashfs: %s: %s: no power loss can be judged\n", state_file, why);
    abort();
}

static void state_put(FILE *f, const void *p, size_t n)
{
    if (n && fwrite(p, 1, n, f) != n)
        state_bad("cannot write the state");
}

static void state_get(FILE *f, void *p, size_t n)
{
    if (n && fread(p, 1, n, f) != n)
        state_bad("the state is short");
}

/* Called with the lock held, by a process that ends while the power stays on. */
static void state_save(void)
{
    relocate_stale_files(false, false);
    FILE *f = fopen(state_file, "w");
    if (!f)
        state_bad("cannot make the state");
    struct state_head h = {.pid = (int)getpid(), .saved_counter = saved_counter, .tsave_counter = tsave_counter, .ndops = ndops};
    memcpy(h.magic, STATE_MAGIC, sizeof h.magic);
    snprintf(h.lying_dir, sizeof h.lying_dir, "%s", lying_dir);
    struct stat st;
    for (int pass = 0; pass < 2; pass++) { /* the count, then the records */
        if (pass)
            state_put(f, &h, sizeof h);
        for (size_t i = 0; i < nfiles; i++) {
            file *r = &files[i];
            if (!r->used || !file_path_stat(r, &st) || (!r->lying && !r->nold && !r->ndirty && !r->tsave && r->durable == st.st_size))
                continue; /* all of it is durable: as a file the next process never heard of */
            if (!pass) {
                h.nfiles++;
                continue;
            }
            struct state_file_rec s = {.dev = r->dev, .ino = r->ino, .npath = strlen(r->path) + 1, .ndirty = (uint64_t)r->ndirty,
                                       .nold = r->nold, .tsave_ndops = r->tsave_ndops, .durable = r->durable,
                                       .tsave_len = r->tsave_len, .tsave = r->tsave, .lying = r->lying};
            state_put(f, &s, sizeof s);
            state_put(f, r->path, s.npath);
            state_put(f, r->dirty, s.ndirty * sizeof *r->dirty);
            state_put(f, r->old, s.nold * sizeof *r->old);
        }
    }
    for (size_t i = 0; i < ndops; i++) {
        dirop *d = &dops[i];
        struct state_op_rec s = {.dev = d->dev, .ino = d->ino, .na = strlen(OP_A(d)) + 1, .nb = d->b ? strlen(OP_B(d)) + 1 : 0,
                                 .nsaved = d->saved ? strlen(OP_SAVED(d)) + 1 : 0, .kind = d->kind, .done = d->done,
                                 .isdir = d->isdir};
        state_put(f, &s, sizeof s);
        state_put(f, OP_A(d), s.na);
        state_put(f, OP_B(d), s.nb);
        state_put(f, OP_SAVED(d), s.nsaved);
    }
    if (fclose(f) != 0)
        state_bad("cannot write the state");
}

static void state_str(FILE *f, char *out, uint64_t n)
{
    if (n > PATH_MAX)
        state_bad("a path is too long");
    out[0] = '\0';
    state_get(f, out, n);
}

static void dren_add(size_t opi);

/* At the start, before any thread: the records of the process before this one. */
static void state_load(void)
{
    FILE *f = fopen(state_file, "r");
    if (!f) {
        if (errno != ENOENT)
            state_bad("cannot read the state");
        return; /* the first life */
    }
    struct state_head h;
    state_get(f, &h, sizeof h);
    if (memcmp(h.magic, STATE_MAGIC, sizeof h.magic) != 0)
        state_bad("not a state of this shim");
    saved_counter = h.saved_counter;
    tsave_counter = h.tsave_counter;
    memcpy(lying_dir, h.lying_dir, sizeof lying_dir);
    char path[PATH_MAX], b[PATH_MAX], saved[PATH_MAX];
    for (uint64_t i = 0; i < h.nfiles; i++) {
        struct state_file_rec s;
        struct stat st;
        state_get(f, &s, sizeof s);
        state_str(f, path, s.npath);
        if (stat(path, &st) != 0 || (uint64_t)st.st_dev != s.dev || (uint64_t)st.st_ino != s.ino)
            state_bad("it is not of this tree (a file is gone or is another one)");
        file *r = file_new(st.st_dev, st.st_ino, path);
        r->durable = s.durable;
        r->lying = s.lying;
        r->tsave_len = s.tsave_len;
        r->tsave_ndops = s.tsave_ndops;
        if (s.tsave) { /* the copy is named by the pid of its process */
            char from[PATH_MAX];
            snprintf(from, sizeof from, "%s/.crashfs_tsave_%d_%u", root, h.pid, s.tsave);
            tsave_name(s.tsave, b);
            if (strcmp(from, b) != 0 && real_rename(from, b) != 0)
                state_bad("a copy it names is gone");
            r->tsave = s.tsave;
        }
        for (uint64_t k = 0; k < s.ndirty; k++) {
            struct dirty_ext e;
            state_get(f, &e, sizeof e);
            dirty_add(r, e.off, e.len);
        }
        for (uint64_t k = 0; k < s.nold; k++) {
            struct old_sector o;
            state_get(f, &o, sizeof o);
            memcpy(old_new(r, o.off)->data, o.data, SECTOR);
        }
    }
    for (uint64_t i = 0; i < h.ndops; i++) {
        struct state_op_rec s;
        state_get(f, &s, sizeof s);
        state_str(f, path, s.na);
        state_str(f, b, s.nb);
        state_str(f, saved, s.nsaved);
        size_t k = add_dirop((op_kind)s.kind, path, s.nb ? b : NULL, s.nsaved ? saved : NULL);
        dops[k].done = s.done;
        dops[k].isdir = s.isdir;
        dops[k].dev = (dev_t)s.dev;
        dops[k].ino = (ino_t)s.ino;
        if (dops[k].kind == OP_RENAME && dops[k].isdir)
            dren_add(k);
    }
    fclose(f);
    real_unlink(state_file); /* used once: a process that is killed from outside leaves none, and the next would take an old one */
}

/* Exported (see CRASHFS_STATE above): what this process has not synced becomes the next one's to know. Holds the lock until the
 * take, so the caller must do nothing with a tracked file in between, and start the other process with posix_spawn (a fork would
 * inherit the lock). */
__attribute__((visibility("default"))) void crashfs_give(void);
void crashfs_give(void)
{
    pthread_mutex_lock(&lock);
    if (!state_file[0])
        state_bad("CRASHFS_STATE is not set");
    state_save();
}

/* Exported: the other process is gone and has left its state. What this one knew went into that. */
__attribute__((visibility("default"))) void crashfs_take(void);
void crashfs_take(void)
{
    if (access(state_file, F_OK) != 0) /* taken as "nothing is unsynced", it would let every test pass */
        state_bad("the process between left none");
    for (size_t i = 0; i < nfiles; i++)
        if (files[i].used) {
            files[i].tsave = 0; /* the copy is the other's now, under its name */
            record_drop(files[i].dev, files[i].ino);
        }
    ndops = ndren = 0;
    arena_used = 8;
    state_load();
    pthread_mutex_unlock(&lock);
}

/* CRASHFS_MODE=kill: called with the lock held, just before the operation `what` of `path`. */
__attribute__((noreturn)) static void kill_now(const char *what, const char *path)
{
    state_save();
    char msg[PATH_MAX + 64];
    int n = snprintf(msg, sizeof msg, "crashfs: killed before %s of %s, the power stays on\n", what, path);
    if (real_write(2, msg, (size_t)n) < 0) {
    }
    for (;;)
        syscall(SYS_exit_group, 98);
}

/* A DONTNEED of the lying file `f` over [off, off + len) (len 0: to the end): its whole pages in there are clean, so they go, and
 * what is read from now on is the disk's. */
static void lie_drop(file *f, int fd, off_t off, off_t len)
{
    struct stat st;
    char self[64];
    snprintf(self, sizeof self, "/proc/self/fd/%d", fd); /* the caller's may be read only */
    int wfd = real_open(self, O_WRONLY | O_CLOEXEC, 0);
    if (wfd < 0 || fstat(fd, &st) != 0) {
        if (wfd >= 0)
            real_close(wfd);
        return;
    }
    const off_t lo = (off + LIE_PAGE - 1) / LIE_PAGE * LIE_PAGE;
    off_t hi = len == 0 || off + len >= st.st_size ? st.st_size : (off + len) / LIE_PAGE * LIE_PAGE;
    if (f->tsave) {
        if (lo == 0 && hi == st.st_size) {
            tsave_restore(f, wfd);
            f->durable = f->tsave_len;
            tsave_drop(f);
            f->lying = false;
        }
        real_close(wfd);
        return;
    }
    size_t n = 0;
    for (size_t i = 0; i < f->nold; i++) {
        struct old_sector *o = &f->old[i];
        off_t l = f->durable - o->off < SECTOR ? f->durable - o->off : SECTOR;
        if (o->off < lo || o->off >= hi || relit_has(f, o->off / LIE_PAGE)) /* outside, or dirty again */
            f->old[n++] = *o;
        else if (l > 0 && real_pwrite(wfd, o->data, (size_t)l, o->off) != l)
            state_bad("cannot show what the disk holds");
    }
    f->nold = n;
    static const char zeros[SECTOR];
    for (off_t at = f->durable > lo ? f->durable : lo; at < hi;) {
        off_t e = (at / SECTOR + 1) * SECTOR;
        e = e < hi ? e : hi;
        if (!relit_has(f, at / LIE_PAGE) && real_pwrite(wfd, zeros, (size_t)(e - at), at) != e - at)
            state_bad("cannot show what the disk holds");
        at = e;
    }
    real_close(wfd);
    if (lo == 0 && hi == st.st_size && !f->nrelit)
        f->lying = false;
}

/* Called with the lock held, before each tracked operation. In eio mode a
 * fault only becomes due here; eio_now() injects it at the next write or sync. */
static void maybe_crash(void)
{
    ops++;
    if (kill_mode) {
        if (!crash_requested && ops > warmup && prob > 0 && urand() < prob)
            crash_requested = 1;
        if (crash_requested && !eio_only[0] && !eio_on[0] && !eio_dir[0])
            kill_now("an operation", root);
        return; /* eio_now finds the one that was named */
    }
    if (eio_mode) {
        if (eio_done && crash_requested) /* a process that carried on after the error loses power */
            power_loss();
        if (!eio_done && !crash_requested && ops > warmup && prob > 0 && urand() < prob)
            crash_requested = 1;
        return;
    }
    if (crash_requested || (ops > warmup && prob > 0 && urand() < prob))
        power_loss();
}

/* A sync of a file (or directory) of which everything is on the disk already: neither its failure nor a death before it
 * leaves anything to be mistaken about. */
static bool sync_is_idle(int fd)
{
    struct stat st;
    if (fstat(fd, &st) != 0)
        return false;
    if (S_ISDIR(st.st_mode)) {
        char now[PATH_MAX];
        for (size_t i = 0; i < ndops; i++)
            if (!dops[i].done && (op_now(i, OP_DIR(&dops[i]), now), !strcmp(now, fdpath[fd])))
                return false;
        return true;
    }
    file *f = file_of_fd(fd);
    if (f && f->lying && lie_pages)
        return !f->nrelit; /* what it lies about is lost already */
    return f && !f->lying && !f->ndirty && !f->nold && !f->tsave && f->durable == st.st_size;
}

/* Called with the lock held by a write or sync of fd: true if it must fail
 * with EIO now. Marks the file (or directory) as lying from here on. */
static bool eio_now(int fd, const char *what)
{
    if ((!eio_mode && !kill_mode) || eio_done || !crash_requested)
        return false;
    const char *base = strrchr(fdpath[fd], '/') ? strrchr(fdpath[fd], '/') + 1 : fdpath[fd];
    if (eio_only[0] && strncmp(base, eio_only, strlen(eio_only)) != 0)
        return false;
    if (eio_on[0] && strcmp(what, eio_on) != 0)
        return false;
    if (eio_dir[0] && (strncmp(fdpath[fd], eio_dir, strlen(eio_dir)) != 0 || fdpath[fd][strlen(eio_dir)] != '/'))
        return false;
    if (state_file[0] && eio_only[0] && strstr(what, "sync") && sync_is_idle(fd))
        return false;
    if (kill_mode)
        kill_now(what, fdpath[fd]);
    eio_done = true;
    crash_requested = 0;
    struct stat st;
    if (fstat(fd, &st) == 0 && S_ISDIR(st.st_mode)) {
        snprintf(lying_dir, sizeof lying_dir, "%s", fdpath[fd]);
    } else {
        file *f = file_of_fd(fd);
        if (f)
            f->lying = true;
    }
    char msg[PATH_MAX + 64];
    int n = snprintf(msg, sizeof msg, "crashfs: EIO on %s of %s\n", what, fdpath[fd]);
    if (real_write(2, msg, (size_t)n) < 0) {
    }
    if (mark[0]) {
        int m = real_open(mark, O_WRONLY | O_CREAT | O_TRUNC, 0644);
        if (m >= 0) {
            if (mark_slow_ms)
                usleep(mark_slow_ms * 1000);
            n = snprintf(msg, sizeof msg, "%s\n", fdpath[fd]);
            if (real_write(m, msg, (size_t)n) < 0) {
            }
            real_close(m);
        }
    }
    return true;
}

/* After an injected EIO the process may exit on its own (fail-stop) or be
 * stopped: either way, what its lying syncs did not make durable is gone.
 * With CRASHFS_AT_EXIT the power fails just after a process that finished
 * (a command line tool: what it reported done must be on disk). */
__attribute__((destructor)) static void fini(void)
{
    if (state_file[0] && active && !loss_at_exit) { /* the process ends, the power stays on */
        if (getpid() == init_pid) {
            pthread_mutex_lock(&lock); /* never released, as below */
            state_save();
        }
        return;
    }
    if (!eio_done && !(loss_at_exit && active)) {
        for (size_t i = 0; i < nfiles; i++) /* no power loss: the copies kept for one are not left in the directory */
            tsave_drop(&files[i]);
        if (getpid() == init_pid) {
            for (size_t i = 0; active && i < ndops; i++)
                if (!dops[i].done && dops[i].saved) {
                    char snow[PATH_MAX];
                    op_now(i, OP_SAVED(&dops[i]), snow);
                    rm_tree(snow);
                    dops[i].saved = 0;
                }
        }
        return;
    }
    pthread_mutex_lock(&lock); /* never released: no thread writes after this */
    rollback();
    if (exit_mark[0]) {
        char mp[PATH_MAX + 16];
        snprintf(mp, sizeof mp, "%s.%d", exit_mark, (int)getpid());
        int m = real_open(mp, O_WRONLY | O_CREAT | O_TRUNC, 0644);
        if (m >= 0)
            real_close(m);
    }
    static const char msg[] = "crashfs: at exit, unsynced data lost\n";
    if (real_write(2, msg, sizeof msg - 1) < 0) {
    }
}

/* ----------------------------------------------------------- misdirect */

static unsigned long md_seq; /* faults injected by this process */

static bool md_part(const char *p)
{
    size_t n = strlen(p);
    return n > 5 && !strcmp(p + n - 5, ".part");
}

/* A file of the database: inside the root, not a lock or the shim's own leftovers, and of the kind
 * CRASHFS_MD_FILES asks for. */
static bool md_eligible(const char *p)
{
    if (!active || strncmp(p, root, rootlen) != 0 || p[rootlen] != '/')
        return false;
    const char *base = strrchr(p, '/') + 1;
    if (base[0] == '.' || !strcmp(base, "LOCK"))
        return false;
    return md_files == 0 || (md_files == 1) == md_part(base);
}

static void md_note(const char *fmt, ...)
{
    char msg[3 * PATH_MAX];
    int n = snprintf(msg, sizeof msg, "crashfs[%d] misdirect %lu: ", (int)getpid(), ++md_seq);
    va_list ap;
    va_start(ap, fmt);
    n += vsnprintf(msg + n, sizeof msg - (size_t)n, fmt, ap);
    va_end(ap);
    if (n >= (int)sizeof msg - 1)
        n = (int)sizeof msg - 2;
    msg[n++] = '\n';
    int fd = md_log[0] ? real_open(md_log, O_WRONLY | O_APPEND | O_CREAT | O_CLOEXEC, 0644) : 2;
    if (fd >= 0 && real_write(fd, msg, (size_t)n) < 0) {
    }
    if (fd > 2)
        real_close(fd);
}

static uint64_t md_below(uint64_t n) { return n ? (uint64_t)(urand() * (double)n) % n : 0; }

/* A chunk [*a, *a + *c) of [off, off + n): one 512 or 4096-byte block, aligned in the file or not, or all of a
 * smaller request. */
static void md_chunk(off_t off, size_t n, off_t *a, size_t *c)
{
    size_t want = urand() < 0.5 ? 512 : 4096;
    *c = n < want ? n : want;
    off_t at = off + (off_t)md_below(n - *c + 1);
    if (urand() < 0.5) { /* aligned to its size in the file, where that stays inside the request */
        off_t al = at / (off_t)want * (off_t)want;
        if (al >= off && al + (off_t)*c <= off + (off_t)n)
            at = al;
    }
    *a = at;
}

/* Where a misdirected chunk of `c` bytes meant for `a` in `path` lands: another offset of it (when it has data),
 * or another file of its directory, at a random offset or at `a`. Writes the destination's path and returns its
 * offset; -1 if there is nowhere (an empty directory and file). */
static off_t md_dest(const char *path, ino_t self, off_t size, off_t a, size_t c, char *dest)
{
    double kind = urand();
    if (kind < 0.5 || size == 0) { /* another file of the directory */
        char dir[PATH_MAX];
        dir_of(path, dir);
        DIR *d = opendir(dir);
        char pick[PATH_MAX] = "";
        off_t psize = 0;
        unsigned seen = 0;
        struct dirent *e;
        while (d && (e = readdir(d)) != NULL) {
            char p[PATH_MAX + 256];
            struct stat st;
            snprintf(p, sizeof p, "%s/%s", dir, e->d_name);
            if (!md_eligible(p) || stat(p, &st) != 0 || !S_ISREG(st.st_mode) || st.st_ino == self || st.st_size == 0)
                continue;
            if (md_below(++seen) == 0) { /* reservoir: each file equally likely */
                snprintf(pick, sizeof pick, "%.*s", PATH_MAX - 1, p);
                psize = st.st_size;
            }
        }
        if (d)
            real_closedir(d);
        if (pick[0]) {
            snprintf(dest, PATH_MAX, "%s", pick);
            if (kind < 0.2 && a < psize) /* the offset it was meant for, in the wrong file */
                return a;
            off_t o = (off_t)md_below((uint64_t)psize);
            return urand() < 0.5 ? o / (off_t)c * (off_t)c : o;
        }
        if (size == 0)
            return -1;
    }
    snprintf(dest, PATH_MAX, "%s", path);
    for (int i = 0; i < 8; i++) { /* another offset of the same file, not where it was meant to go */
        off_t o = (off_t)md_below((uint64_t)size);
        if (urand() < 0.5)
            o = o / 512 * 512;
        if (o != a)
            return o;
    }
    return -1;
}

static void md_pwrite_all(int fd, const char *buf, size_t n, off_t off)
{
    while (n > 0) {
        ssize_t r = real_pwrite(fd, buf, n, off);
        if (r <= 0)
            return;
        buf += r, n -= (size_t)r, off += r;
    }
}

/* A write of n bytes at `off` (for write(): where the file position or O_APPEND puts it) with one chunk sent
 * elsewhere. Called with the lock held; returns n, or -1 if it could not set up the fault (then nothing was
 * written and the caller writes normally). */
static ssize_t md_write(int fd, const void *buf, size_t n, off_t off, bool positional)
{
    struct stat st;
    if (n == 0 || fstat(fd, &st) != 0 || !S_ISREG(st.st_mode))
        return -1;
    int fl = fcntl(fd, F_GETFL);
    if (!positional)
        off = (fl & O_APPEND) ? st.st_size : lseek(fd, 0, SEEK_CUR);
    if (off < 0)
        return -1;
    off_t a;
    size_t c;
    md_chunk(off, n, &a, &c);
    char dest[PATH_MAX];
    off_t to = md_dest(fdpath[fd], st.st_ino, st.st_size, a, c, dest);
    if (to < 0)
        return -1;
    /* the file's own descriptor may be O_APPEND, where Linux appends a pwrite wherever it was aimed */
    char self[64];
    snprintf(self, sizeof self, "/proc/self/fd/%d", fd);
    int wfd = real_open(self, O_WRONLY | O_CLOEXEC, 0);
    if (wfd < 0)
        return -1;
    const char *b = buf;
    md_pwrite_all(wfd, b, (size_t)(a - off), off);
    md_pwrite_all(wfd, b + (a - off) + c, n - (size_t)(a - off) - c, a + (off_t)c);
    if (a + (off_t)c > st.st_size && a + (off_t)c == off + (off_t)n && real_ftruncate(wfd, off + (off_t)n) != 0) {
    } /* the file still grows: the chunk's place reads as zeros */
    int dfd = strcmp(dest, fdpath[fd]) ? real_open(dest, O_WRONLY | O_CLOEXEC, 0) : wfd;
    struct stat ds;
    size_t m = 0;
    if (dfd >= 0 && fstat(dfd, &ds) == 0 && to < ds.st_size) {
        m = (size_t)(ds.st_size - to) < c ? (size_t)(ds.st_size - to) : c;
        md_pwrite_all(dfd, b + (a - off), m, to);
    }
    if (dfd >= 0 && dfd != wfd)
        real_close(dfd);
    real_close(wfd);
    if (!positional && !(fl & O_APPEND))
        lseek(fd, off + (off_t)n, SEEK_SET);
    md_note("write %s [%lld, +%zu) of a %zu-byte write at %lld -> %s at %lld (%zu bytes)", fdpath[fd],
            (long long)a, c, n, (long long)off, dest, (long long)to, m);
    return (ssize_t)n;
}

/* After a read of r bytes at `off` into buf: one chunk of it replaced by bytes from another offset of the file. */
static void md_read(int fd, void *buf, size_t r, off_t off)
{
    struct stat st;
    if (r == 0 || off < 0 || fstat(fd, &st) != 0 || !S_ISREG(st.st_mode) || st.st_size < 2)
        return;
    off_t a;
    size_t c;
    md_chunk(off, r, &a, &c);
    if ((off_t)c > st.st_size)
        return;
    off_t from = (off_t)md_below((uint64_t)(st.st_size - (off_t)c + 1));
    if (urand() < 0.5 && from / 512 * 512 != a)
        from = from / 512 * 512;
    if (from == a)
        return;
    ssize_t got = real_pread(fd, (char *)buf + (a - off), c, from);
    md_note("read %s [%lld, +%zu) of a %zu-byte read at %lld <- from %lld (%zd bytes)", fdpath[fd], (long long)a, c,
            r, (long long)off, (long long)from, got);
}

/* --------------------------------------------------------------- hooks */

static void fd_clear_locked(int fd)
{
    if (fd >= 0 && fd < MAX_FDS) {
        __atomic_store_n(&fd_wal[fd], 0, __ATOMIC_RELEASE);
        if (fdpath[fd]) {
            free(fdpath[fd]);
            fdpath[fd] = NULL;
            while (max_fd > 0 && !fdpath[max_fd - 1])
                max_fd--;
        }
    }
}

static void fd_set_locked(int fd, const char *path, dev_t dev, ino_t ino)
{
    if (fd < 0 || fd >= MAX_FDS)
        return;
    char real[PATH_MAX], link[64];
    size_t len = path ? strlen(path) : 0;
    if (path && (strstr(path, "/../") || (len > 3 && !strcmp(path + len - 3, "/..")))) { /* its entries are kept by its own name */
        snprintf(link, sizeof link, "/proc/self/fd/%d", fd);
        ssize_t n = readlink(link, real, sizeof real - 1);
        if (n > 0) {
            real[n] = '\0';
            path = tracked(real) ? real : NULL;
        }
    }
    free(fdpath[fd]);
    fdpath[fd] = path ? strdup(path) : NULL;
    __atomic_store_n(&fd_wal[fd], is_wal_log_path(fdpath[fd]), __ATOMIC_RELEASE);
    fddev[fd] = dev;
    fdino[fd] = ino;
    if (fdpath[fd]) {
        if (fd + 1 > max_fd)
            max_fd = fd + 1;
    } else {
        while (max_fd > 0 && !fdpath[max_fd - 1])
            max_fd--;
    }
}

/* A descriptor number open() hands out is not the file a record of it names any more: that one was closed where this
 * shim does not see it (glibc's closedir of an fdopendir(dup(fd))). A stale record made an fsync of a file outside
 * the root fail as an EIO on a directory inside it. */
static void fd_forget(int fd)
{
    if (fd >= 0 && fd < MAX_FDS && fdpath[fd]) {
        pthread_mutex_lock(&lock);
        fd_clear_locked(fd);
        pthread_mutex_unlock(&lock);
    }
}

int closedir(DIR *d)
{
    fd_forget(dirfd(d));
    return real_closedir(d);
}

/* misdirect mode: remember the descriptor of a database file, nothing else */
static int md_open(int dirfd, const char *name, int flags, mode_t mode, bool at, const char *path)
{
    int fd = at ? real_openat(dirfd, name, flags, mode) : real_open(name, flags, mode);
    fd_forget(fd);
    struct stat st;
    if (fd >= 0 && fd < MAX_FDS && md_eligible(path) && fstat(fd, &st) == 0 && S_ISREG(st.st_mode)) {
        pthread_mutex_lock(&lock);
        fd_set_locked(fd, path, st.st_dev, st.st_ino);
        pthread_mutex_unlock(&lock);
    }
    return fd;
}

static int do_open(int dirfd, const char *name, int flags, mode_t mode, bool at)
{
    char path[PATH_MAX];
    path_of_at(at ? dirfd : AT_FDCWD, name, path);
    if (md_mode)
        return md_open(dirfd, name, flags, mode, at, path);
    if (!tracked(path)) {
        int fd = at ? real_openat(dirfd, name, flags, mode) : real_open(name, flags, mode);
        fd_forget(fd);
        return fd;
    }
    pthread_mutex_lock(&lock);
    maybe_crash();
    struct stat st;
    bool existed = stat(path, &st) == 0;
    file *tf = NULL;
    struct { /* what the file was before tsave_trunc: an open that FAILS truncated nothing (round 15, VERIFY14: EMFILE, EEXIST) */
        unsigned tsave;
        off_t tsave_len, durable;
        size_t tsave_ndops;
        int ndirty;
        size_t nold;
    } keep = {0, 0, 0, 0, 0, 0};
    if ((flags & O_TRUNC) && existed && S_ISREG(st.st_mode)) {
        tf = file_get(path, false);
        if (tf) { /* the same file, truncated: not a removal and a new file (round 14), whatever O_CREAT says */
            keep.tsave = tf->tsave, keep.tsave_len = tf->tsave_len, keep.tsave_ndops = tf->tsave_ndops;
            keep.durable = tf->durable, keep.ndirty = tf->ndirty, keep.nold = tf->nold;
            tsave_trunc(tf, path);
        }
    }
    int fd = at ? real_openat(dirfd, name, flags, mode) : real_open(name, flags, mode);
    if (fd < 0 && tf) {
        if (tf->tsave != keep.tsave)
            tsave_drop(tf); /* the copy this call made */
        tf->tsave = keep.tsave;
        tf->tsave_len = keep.tsave_len;
        tf->tsave_ndops = keep.tsave_ndops;
        tf->durable = keep.durable; /* dirty and old are kept as they were: tsave_trunc only set their counts to 0 */
        tf->ndirty = keep.ndirty;
        tf->nold = keep.nold;
    }
    if (fd >= 0) {
        if ((flags & O_CREAT) && !existed) {
            add_dirop(OP_CREATE, path, NULL, NULL);
            file_get(path, true);
        } else {
            file_get(path, false);
        }
        if (fd < MAX_FDS) {
            dev_t dev = 0;
            ino_t ino = 0;
            if (fstat(fd, &st) == 0) {
                dev = st.st_dev;
                ino = st.st_ino;
            }
            fd_set_locked(fd, path, dev, ino);
        }
    }
    pthread_mutex_unlock(&lock);
    return fd;
}

int open(const char *name, int flags, ...)
{
    mode_t mode = 0;
    if (flags & (O_CREAT | O_TMPFILE)) {
        va_list ap;
        va_start(ap, flags);
        mode = (mode_t)va_arg(ap, int);
        va_end(ap);
    }
    return do_open(AT_FDCWD, name, flags, mode, false);
}

int openat(int dirfd, const char *name, int flags, ...)
{
    mode_t mode = 0;
    if (flags & (O_CREAT | O_TMPFILE)) {
        va_list ap;
        va_start(ap, flags);
        mode = (mode_t)va_arg(ap, int);
        va_end(ap);
    }
    return do_open(dirfd, name, flags, mode, true);
}

int open64(const char *name, int flags, ...) __attribute__((alias("open")));
int openat64(int dirfd, const char *name, int flags, ...) __attribute__((alias("openat")));

/* glibc's fortified headers (_FORTIFY_SOURCE, on by default in Ubuntu's compiler at -O1 and up) turn an open without a mode
 * whose flags are not a constant into these, and a read whose buffer's size is known into the _chk forms further down.
 * Without them such a call passed the shim by: the descriptor was unknown to it, so nothing written there was lost at a
 * power loss and no EIO ever met it. CLOCK, LOSSY and TIERS of a database that was there already are opened that way
 * (`writer ? O_RDWR : O_RDONLY`), so on Ubuntu, CI included, their rewrites were never tested. The bug `nofort` leaves
 * them out again. */
int __open_2(const char *name, int flags)
{
    return mut("nofort") ? real_open(name, flags, 0) : do_open(AT_FDCWD, name, flags, 0, false);
}
int __openat_2(int dirfd, const char *name, int flags)
{
    return mut("nofort") ? real_openat(dirfd, name, flags, 0) : do_open(dirfd, name, flags, 0, true);
}
int __open64_2(const char *name, int flags) __attribute__((alias("__open_2")));
int __openat64_2(int dirfd, const char *name, int flags) __attribute__((alias("__openat_2")));

static bool fd_is(int fd) /* the entry is there and the descriptor still is the file it was made for */
{
    struct stat st;
    return fd >= 0 && fd < MAX_FDS && fdpath[fd] && fstat(fd, &st) == 0 && st.st_dev == fddev[fd] &&
           st.st_ino == fdino[fd];
}

static bool fd_tracked(int fd) /* the lock is not held */
{
    if (fd < 0 || fd >= MAX_FDS || !fdpath[fd])
        return false;
    if (fd_is(fd))
        return true;
    pthread_mutex_lock(&lock); /* closed behind the shim's back: whatever has this number now is not the file */
    if (fdpath[fd] && !fd_is(fd))
        fd_clear_locked(fd);
    bool t = fdpath[fd] != NULL;
    pthread_mutex_unlock(&lock);
    return t;
}

/* CRASHFS_MD_TARGET: does `path` end in the target's file? (the bug mdtanyfile: any file) */
static bool mdt_file(const char *path)
{
    size_t a = strlen(path), b = strlen(mdt.file);
    return mut("mdtanyfile") || (a >= b && !strcmp(path + a - b, mdt.file));
}

/* CRASHFS_MD_TARGET=...:write: this write is the one to lose (lock held). */
static bool mdt_lose_write(int fd, size_t n, off_t off, bool positional)
{
    if (!mdt.set || mdt.kind != 0 || (mdt.done && !mut("mdtrepeat")) || !fd_is(fd) || !mdt_file(fdpath[fd]) || n == 0)
        return false;
    int fl = fcntl(fd, F_GETFL);
    if (!positional) {
        struct stat st;
        off = (fl & O_APPEND) ? (fstat(fd, &st) == 0 ? st.st_size : -1) : lseek(fd, 0, SEEK_CUR);
    }
    if (off < 0 || (!mut("mdtanyrange") && (off + (off_t)n <= mdt.off || off >= mdt.off + (off_t)mdt.len)))
        return false;
    mdt.done = true;
    if (!positional && !(fl & O_APPEND))
        lseek(fd, off + (off_t)n, SEEK_SET);
    md_note("target write %s [%lld, +%zu) lost", fdpath[fd], (long long)off, n);
    return true;
}

/* CRASHFS_MD_TARGET=...:map: a private copy of the whole file with the target range flipped, or MAP_FAILED when this
 * mapping is not the one (lock held). */
static void *mdt_map(int fd, size_t len, int prot)
{
    struct stat st;
    if (!mdt.set || mdt.kind != 1 || (mdt.done && !mut("mdtrepeat")) || !fd_is(fd) || !mdt_file(fdpath[fd]) ||
        fstat(fd, &st) != 0 || (size_t)st.st_size != len || (size_t)mdt.off + mdt.len > len)
        return MAP_FAILED;
    void *p = real_mmap(NULL, len, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    if (p == MAP_FAILED)
        return p;
    size_t got = 0;
    while (got < len) {
        ssize_t r = real_pread(fd, (char *)p + got, len - got, (off_t)got);
        if (r <= 0)
            break;
        got += (size_t)r;
    }
    if (got != len) {
        munmap(p, len);
        return MAP_FAILED;
    }
    if (!mut("mdtnoflip"))
        for (size_t i = 0; i < mdt.len; i++)
            ((unsigned char *)p)[(size_t)mdt.off + i] ^= 0xff;
    if (mprotect(p, len, prot) != 0) {
        munmap(p, len);
        return MAP_FAILED;
    }
    mdt.done = true;
    md_note("target map %s [%lld, +%zu) flipped in a private copy of %zu bytes", fdpath[fd], (long long)mdt.off, mdt.len,
            len);
    return p;
}

/* misdirect mode: a write that may go astray; false if the caller must do it as usual */
static bool md_maybe_write(int fd, const void *buf, size_t n, off_t off, bool positional, ssize_t *r)
{
    pthread_mutex_lock(&lock);
    if (mdt_lose_write(fd, n, off, positional)) {
        *r = (ssize_t)n;
        pthread_mutex_unlock(&lock);
        return true;
    }
    *r = fd_is(fd) && urand() < md_rate ? md_write(fd, buf, n, off, positional) : -1;
    pthread_mutex_unlock(&lock);
    return *r >= 0;
}

ssize_t write(int fd, const void *buf, size_t n)
{
    if (!fd_tracked(fd))
        return real_write(fd, buf, n);
    if (md_mode) {
        ssize_t r;
        return md_maybe_write(fd, buf, n, -1, false, &r) ? r : real_write(fd, buf, n);
    }
    int64_t wal_t0 = 0;
    int wal_slot = wal_io_enter(fd, &wal_t0);
    pthread_mutex_lock(&lock);
    maybe_crash();
    if (eio_now(fd, "write")) {
        if (n > 1 && real_write(fd, buf, n / 2) < 0) { /* a torn record */
        }
        wal_io_leave_locked(wal_slot, wal_t0, wal_t0 ? crash_mono_ns() : 0);
        pthread_mutex_unlock(&lock);
        errno = EIO;
        return -1;
    }
    ssize_t r = real_write(fd, buf, n); /* tsdb only appends with write() */
    if (lie_pages && r > 0)
        relit_note(file_of_fd(fd), lseek(fd, 0, SEEK_CUR) - r, r);
    wal_io_leave_locked(wal_slot, wal_t0, wal_t0 ? crash_mono_ns() : 0);
    pthread_mutex_unlock(&lock);
    return r;
}

ssize_t pwrite(int fd, const void *buf, size_t n, off_t off)
{
    if (!fd_tracked(fd))
        return real_pwrite(fd, buf, n, off);
    if (md_mode) {
        ssize_t r;
        return md_maybe_write(fd, buf, n, off, true, &r) ? r : real_pwrite(fd, buf, n, off);
    }
    int64_t wal_t0 = 0;
    int wal_slot = wal_io_enter(fd, &wal_t0);
    pthread_mutex_lock(&lock);
    maybe_crash();
    file *f = file_of_fd(fd);
    bool fail = eio_now(fd, "pwrite");
    if (fail)
        n = n > 1 ? n / 2 : 0;
    const off_t durable = f ? f->durable : 0;
    const size_t nold = f ? f->nold : 0;
    const bool rewrite = f && off < durable; /* a rewrite of durable data */
    if (rewrite)
        keep_old(f, fd, off, off + (off_t)n);
    ssize_t r = real_pwrite(fd, buf, n, off);
    if (rewrite && r <= 0) { /* nothing was written (EBADF on an O_RDONLY descriptor, ENOSPC, EIO): nothing was rewritten */
        f->nold = nold;
    } else if (rewrite && rewrite_zero) { /* the bytes that were written, no more (a short write rewrote less) */
        off_t end = off + (off_t)r;
        dirty_add(f, off, (end < durable ? end : durable) - off);
    }
    if (!fail && r > 0)
        relit_note(f, off, r);
    wal_io_leave_locked(wal_slot, wal_t0, wal_t0 ? crash_mono_ns() : 0);
    pthread_mutex_unlock(&lock);
    if (fail) {
        errno = EIO;
        return -1;
    }
    return r;
}

ssize_t pwrite64(int fd, const void *buf, size_t n, off_t off) __attribute__((alias("pwrite")));

/* writev and pwritev of a tracked file: gathered and passed to write and pwrite above, so they count as operations,
 * wait for the lock while a power loss rolls back, and keep the old sectors of a rewrite like any other write */
static void *gather(const struct iovec *iov, int cnt, size_t *n)
{
    size_t t = 0;
    for (int i = 0; i < cnt; i++)
        t += iov[i].iov_len;
    char *b = malloc(t ? t : 1);
    if (!b)
        return NULL;
    size_t o = 0;
    for (int i = 0; i < cnt; i++) {
        memcpy(b + o, iov[i].iov_base, iov[i].iov_len);
        o += iov[i].iov_len;
    }
    *n = t;
    return b;
}

ssize_t writev(int fd, const struct iovec *iov, int cnt)
{
    if (!fd_tracked(fd) || cnt < 0)
        return real_writev(fd, iov, cnt);
    size_t n;
    void *b = gather(iov, cnt, &n);
    if (!b) {
        errno = ENOMEM;
        return -1;
    }
    ssize_t r = write(fd, b, n);
    int e = errno;
    free(b);
    errno = e;
    return r;
}

ssize_t pwritev(int fd, const struct iovec *iov, int cnt, off_t off)
{
    if (!fd_tracked(fd) || cnt < 0)
        return real_pwritev(fd, iov, cnt, off);
    size_t n;
    void *b = gather(iov, cnt, &n);
    if (!b) {
        errno = ENOMEM;
        return -1;
    }
    ssize_t r = pwrite(fd, b, n, off);
    int e = errno;
    free(b);
    errno = e;
    return r;
}

ssize_t pwritev64(int fd, const struct iovec *iov, int cnt, off_t off) __attribute__((alias("pwritev")));

ssize_t read(int fd, void *buf, size_t n)
{
    if (!md_mode || !fd_tracked(fd))
        return real_read(fd, buf, n);
    off_t off = lseek(fd, 0, SEEK_CUR);
    ssize_t r = real_read(fd, buf, n);
    pthread_mutex_lock(&lock);
    if (r > 0 && fd_is(fd) && urand() < md_rate)
        md_read(fd, buf, (size_t)r, off);
    pthread_mutex_unlock(&lock);
    return r;
}

ssize_t pread(int fd, void *buf, size_t n, off_t off)
{
    if (!md_mode || !fd_tracked(fd))
        return real_pread(fd, buf, n, off);
    ssize_t r = real_pread(fd, buf, n, off);
    pthread_mutex_lock(&lock);
    if (r > 0 && fd_is(fd) && urand() < md_rate)
        md_read(fd, buf, (size_t)r, off);
    pthread_mutex_unlock(&lock);
    return r;
}

ssize_t pread64(int fd, void *buf, size_t n, off_t off) __attribute__((alias("pread")));

/* The fortified reads (see __open_2): the same reads, with the check they were made for. */
ssize_t __read_chk(int fd, void *buf, size_t n, size_t buflen)
{
    if (n > buflen)
        abort();
    return mut("nofort") ? real_read(fd, buf, n) : read(fd, buf, n);
}
ssize_t __pread_chk(int fd, void *buf, size_t n, off_t off, size_t buflen)
{
    if (n > buflen)
        abort();
    return mut("nofort") ? real_pread(fd, buf, n, off) : pread(fd, buf, n, off);
}
ssize_t __pread64_chk(int fd, void *buf, size_t n, off_t off, size_t buflen) __attribute__((alias("__pread_chk")));

/* misdirect mode, a part mapped for reading: sometimes a private copy with one chunk from elsewhere in the file.
 * Mappings of anything else, and every mapping before init loaded the real mmap, go straight through. */
void *mmap(void *addr, size_t len, int prot, int flags, int fd, off_t off)
{
    if (!real_mmap)
        return (void *)syscall(SYS_mmap, addr, len, prot, flags, fd, off);
    if (!md_mode || !fd_tracked(fd) || (prot & PROT_WRITE) || !(flags & MAP_SHARED) || off != 0 || addr ||
        len > ((size_t)1 << 28))
        return real_mmap(addr, len, prot, flags, fd, off);
    pthread_mutex_lock(&lock);
    void *tp = mdt_map(fd, len, prot);
    if (tp != MAP_FAILED) {
        pthread_mutex_unlock(&lock);
        return tp;
    }
    bool fault = fd_is(fd) && md_part(fdpath[fd]) && urand() < md_map_rate;
    struct stat st;
    void *p = MAP_FAILED;
    if (fault && fstat(fd, &st) == 0 && (size_t)st.st_size == len && len >= 2)
        p = real_mmap(NULL, len, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    if (p != MAP_FAILED) {
        size_t got = 0;
        while (got < len) {
            ssize_t r = real_pread(fd, (char *)p + got, len - got, (off_t)got);
            if (r <= 0)
                break;
            got += (size_t)r;
        }
        off_t a, from;
        size_t c;
        md_chunk(0, len, &a, &c);
        from = (off_t)md_below(len - c + 1);
        if (urand() < 0.5)
            from = from / 512 * 512;
        if (got != len || from == a || real_pread(fd, (char *)p + a, c, from) != (ssize_t)c ||
            mprotect(p, len, prot) != 0) {
            munmap(p, len);
            p = MAP_FAILED;
        } else {
            md_note("map %s [%lld, +%zu) of %zu bytes <- from %lld", fdpath[fd], (long long)a, c, len,
                    (long long)from);
        }
    }
    pthread_mutex_unlock(&lock);
    return p != MAP_FAILED ? p : real_mmap(addr, len, prot, flags, fd, off);
}

void *mmap64(void *addr, size_t len, int prot, int flags, int fd, off_t off) __attribute__((alias("mmap")));

static void drop_saved_op(size_t i)
{
    if ((dops[i].kind != OP_UNLINK && dops[i].kind != OP_RMDIR && dops[i].kind != OP_RENAME) || !dops[i].saved)
        return;
    /* the unlink/rename/rmdir is durable: the copy kept aside goes now, not at the power loss, so the directory
     * can be emptied and removed in the process (test_snapshot: an install removes v<N>.old). Its
     * inode may be freed and given to a new file: the record goes with its last name (a file
     * still open, or linked elsewhere, gets a new record, durable as it is, at its next use) */
    struct stat sst;
    char snow[PATH_MAX];
    op_now(i, OP_SAVED(&dops[i]), snow);
    if (lstat(snow, &sst) == 0 && S_ISREG(sst.st_mode) && sst.st_nlink == 1)
        record_drop(sst.st_dev, sst.st_ino);
    rm_tree(snow);
    dops[i].saved = 0;
}

static int do_sync(int fd, bool data_only)
{
    if (!fd_tracked(fd) || md_mode)
        return data_only ? real_fdatasync(fd) : real_fsync(fd);
    int64_t wal_t0 = 0;
    int wal_slot = wal_io_enter(fd, &wal_t0);
    pthread_mutex_lock(&lock);
    maybe_crash();
    if (eio_now(fd, data_only ? "fdatasync" : "fsync")) { /* the pages are dropped: nothing becomes durable */
        wal_io_leave_locked(wal_slot, wal_t0, wal_t0 ? crash_mono_ns() : 0);
        pthread_mutex_unlock(&lock);
        errno = EIO;
        return -1;
    }
    if (sync_delay_ms > 0 && ops > warmup && !is_wal_log_path(fdpath[fd])) {
        struct timespec req = {.tv_sec = (time_t)(sync_delay_ms / 1000),
                               .tv_nsec = (long)((sync_delay_ms % 1000) * 1000000u)};
        while (nanosleep(&req, &req) != 0 && errno == EINTR)
            ;
    }
    int r = data_only ? real_fdatasync(fd) : real_fsync(fd);
    int64_t sync_end = wal_t0 ? crash_mono_ns() : 0;
    if (r == 0) {
        struct stat st;
        bool have_st = fstat(fd, &st) == 0;
        if (have_st && S_ISDIR(st.st_mode)) {
            if (lying_dir[0] && !strcmp(lying_dir, fdpath[fd])) {
                wal_io_leave_locked(wal_slot, wal_t0, sync_end);
                pthread_mutex_unlock(&lock);
                return 0;
            }
            /* the directory's entries are durable now */
            char now[PATH_MAX];
            for (size_t i = 0; i < ndops; i++)
                if (!dops[i].done && (op_now(i, OP_DIR(&dops[i]), now), !strcmp(now, fdpath[fd]))) {
                    dops[i].done = true;
                    drop_saved_op(i);
                }
            relocate_stale_files(true, false);
            for (size_t i = 0; i < nfiles; i++) { /* the transaction that carries a truncation commits with the directory's sync */
                struct stat fst;
                char fdir[PATH_MAX];
                if (!files[i].used || !files[i].tsave || !file_path_stat(&files[i], &fst))
                    continue;
                dir_of(files[i].path, fdir);
                if (!strcmp(fdir, fdpath[fd]))
                    tsave_drop(&files[i]);
            }
        } else if (have_st) {
            file *f = file_of_fd(fd);
            if (f && !f->lying) {
                off_t prev_dur = f->durable;
                f->durable = st.st_size;
                f->ndirty = 0;
                f->nold = 0;
                tsave_drop(f); /* the truncation and the new content are durable */
                if (is_wal_log_path(fdpath[fd]) && st.st_size > prev_dur) {
                    int64_t t1 = sync_end ? sync_end : crash_mono_ns();
                    if (t1 > 0) {
                        wal_sync_prev_ns = wal_sync_last_ns;
                        wal_sync_last_ns = t1;
                    }
                }
            } else if (f) {
                relit_sync(f, fd, st.st_size);
            }
        }
    }
    wal_io_leave_locked(wal_slot, wal_t0, sync_end);
    pthread_mutex_unlock(&lock);
    return r;
}

int fsync(int fd) { return do_sync(fd, false); }
int fdatasync(int fd) { return do_sync(fd, true); }

/* Not an operation of its own (nothing on the disk changes): the steps of the sweeps stay where they were. */
int posix_fadvise(int fd, off_t off, off_t len, int advice)
{
    if (advice == POSIX_FADV_DONTNEED && !md_mode && fd_tracked(fd)) {
        pthread_mutex_lock(&lock);
        file *f = file_of_fd(fd);
        if (f && f->lying && !mut("dropkeeps"))
            lie_drop(f, fd, off, len);
        pthread_mutex_unlock(&lock);
    }
    return real_posix_fadvise(fd, off, len, advice);
}
int posix_fadvise64(int fd, off_t off, off_t len, int advice) __attribute__((alias("posix_fadvise")));

int syncfs(int fd)
{
    if (!fd_tracked(fd) || md_mode)
        return real_syncfs(fd);
    pthread_mutex_lock(&lock);
    maybe_crash();
    if (eio_now(fd, "syncfs")) {
        pthread_mutex_unlock(&lock);
        errno = EIO;
        return -1;
    }
    int r = real_syncfs(fd);
    struct stat fs;
    if (r == 0 && fstat(fd, &fs) == 0) {
        relocate_stale_files(false, true);
        for (size_t i = 0; i < nfiles; i++) {
            file *f = &files[i];
            struct stat st;
            if (f->used && !f->lying && file_path_stat(f, &st) && st.st_dev == fs.st_dev) {
                f->durable = st.st_size;
                f->ndirty = 0;
                f->nold = 0;
                tsave_drop(f);
            }
        }
        for (size_t i = 0; i < ndops; i++) {
            struct stat st;
            if (!dops[i].done && !(lying_dir[0] && !strcmp(lying_dir, OP_DIR(&dops[i]))) &&
                (stat(OP_DIR(&dops[i]), &st) != 0 || st.st_dev == fs.st_dev)) {
                dops[i].done = true;
                drop_saved_op(i);
            }
        }
    }
    pthread_mutex_unlock(&lock);
    return r;
}

static void dren_add(size_t opi)
{
    if (ndren == capdren) {
        size_t nc = capdren ? 2 * capdren : 64;
        size_t *nd = realloc(dren, nc * sizeof *dren);
        if (!nd) {
            fprintf(stderr, "crashfs: out of memory: a directory rename is not tracked\n");
            abort();
        }
        dren = nd;
        capdren = nc;
    }
    dren[ndren++] = opi;
}

static int do_rename(int ofd, const char *oldp, int nfd, const char *newp, bool at)
{
    char a[PATH_MAX], b[PATH_MAX];
    path_of_at(at ? ofd : AT_FDCWD, oldp, a);
    path_of_at(at ? nfd : AT_FDCWD, newp, b);
    if (!tracked(a) && !tracked(b))
        return at ? real_renameat(ofd, oldp, nfd, newp) : real_rename(oldp, newp);
    pthread_mutex_lock(&lock);
    maybe_crash();
    struct stat sa, sb;
    if (lstat(a, &sa) == 0 && lstat(b, &sb) == 0 && sa.st_dev == sb.st_dev && sa.st_ino == sb.st_ino) {
        /* POSIX: rename between two hard links of the same inode is a no-op */
        int r = at ? real_renameat(ofd, oldp, nfd, newp) : real_rename(oldp, newp);
        pthread_mutex_unlock(&lock);
        return r;
    }
    char saved[PATH_MAX] = "";
    struct stat st;
    if (stat(b, &st) == 0 && S_ISREG(st.st_mode)) {
        /* replacing an existing file: keep the old one for an undo */
        char hard[PATH_MAX];
        char dir[PATH_MAX];
        dir_of(b, dir);
        snprintf(hard, PATH_MAX, "%s/.crashfs_saved_%d_%u", dir, (int)getpid(), saved_counter++);
        if (syscall(SYS_linkat, AT_FDCWD, b, AT_FDCWD, hard, 0) == 0) /* (not link(): that one is the shim's own, tracked) */
            snprintf(saved, PATH_MAX, "%s", hard);
    }
    int r = at ? real_renameat(ofd, oldp, nfd, newp) : real_rename(oldp, newp);
    if (r == 0) {
        size_t opi = add_dirop(OP_RENAME, a, b, saved[0] ? saved : NULL);
        {
            struct stat ds;
            bool known = lstat(b, &ds) == 0;
            dops[opi].isdir = !known || S_ISDIR(ds.st_mode);
            if (known) {
                dops[opi].dev = ds.st_dev;
                dops[opi].ino = ds.st_ino;
            }
            if (dops[opi].isdir)
                dren_add(opi);
        }
        file_get(b, false);
        if (stat(b, &st) == 0 && S_ISREG(st.st_mode)) { /* a descriptor still open on the file is the file under its new name */
            for (int fd = 0; fd < max_fd; fd++)
                if (fdpath[fd] && !strcmp(fdpath[fd], a)) {
                    char *n = strdup(b);
                    if (n) {
                        free(fdpath[fd]);
                        fdpath[fd] = n;
                        __atomic_store_n(&fd_wal[fd], is_wal_log_path(n), __ATOMIC_RELEASE);
                    }
                }
        }
        if (stat(b, &st) == 0 && S_ISDIR(st.st_mode)) { /* what is inside moved with it */
            for (size_t i = 0; i < nfiles; i++) {
                char p[PATH_MAX];
                if (!files[i].used)
                    continue;
                snprintf(p, sizeof p, "%s", files[i].path);
                rekey(p, a, b);
                file_path_set(&files[i], p);
            }
            for (int fd = 0; fd < max_fd; fd++) {
                char p[PATH_MAX];
                if (!fdpath[fd])
                    continue;
                snprintf(p, sizeof p, "%s", fdpath[fd]);
                rekey(p, a, b);
                char *n = strcmp(p, fdpath[fd]) ? strdup(p) : NULL;
                if (n) {
                    free(fdpath[fd]);
                    fdpath[fd] = n;
                    __atomic_store_n(&fd_wal[fd], is_wal_log_path(n), __ATOMIC_RELEASE);
                }
            }
        }
    } else if (saved[0]) {
        real_unlink(saved);
    }
    pthread_mutex_unlock(&lock);
    return r;
}

int rename(const char *a, const char *b) { return do_rename(AT_FDCWD, a, AT_FDCWD, b, false); }
int renameat(int ofd, const char *a, int nfd, const char *b) { return do_rename(ofd, a, nfd, b, true); }

/* renameat2: the engine renames a retained WAL segment with RENAME_NOREPLACE (the change feed). Flags 0 and NOREPLACE
 * (1) are tracked as a rename, so that a power loss undoes one whose directory was not synced; the other flags
 * (exchange, whiteout) the engine never uses: they pass through untracked. */
int renameat2(int ofd, const char *a, int nfd, const char *b, unsigned flags)
{
    if (flags & ~1u) {
        errno = EINVAL;
        return -1;
    }
    if (flags & 1u) {
        char pb[PATH_MAX];
        path_of_at(nfd, b, pb);
        struct stat st;
        if (lstat(pb, &st) == 0) {
            errno = EEXIST;
            return -1;
        }
    }
    return do_rename(ofd, a, nfd, b, true);
}

static int do_unlink(int dirfd, const char *name, int flags, bool at)
{
    char p[PATH_MAX];
    path_of_at(at ? dirfd : AT_FDCWD, name, p);
    if (!tracked(p) || (at && (flags & ~AT_REMOVEDIR) != 0))
        return at ? real_unlinkat(dirfd, name, flags) : (flags & AT_REMOVEDIR) ? real_rmdir(name) : real_unlink(name);
    pthread_mutex_lock(&lock);
    maybe_crash();
    char saved[PATH_MAX];
    int r;
    if (flags & AT_REMOVEDIR) {
        size_t plen = strlen(p);
        while (plen > 1 && p[plen - 1] == '/')
            p[--plen] = '\0';
        if (keep_dir_aside(p, saved)) {
            add_dirop(OP_RMDIR, p, NULL, saved);
            r = 0;
        } else {
            r = at ? real_unlinkat(dirfd, name, flags) : real_rmdir(name);
        }
    } else if (keep_aside(p, saved)) {
        add_dirop(OP_UNLINK, p, NULL, saved);
        r = 0;
    } else {
        r = at ? real_unlinkat(dirfd, name, flags) : real_unlink(name);
    }
    pthread_mutex_unlock(&lock);
    return r;
}

int unlink(const char *name) { return do_unlink(AT_FDCWD, name, 0, false); }
int rmdir(const char *name) { return do_unlink(AT_FDCWD, name, AT_REMOVEDIR, false); }

/* link and linkat (round 16, VERIFY15): a new hard link is a new directory entry, durable only after an fsync of its directory,
 * like a created file (a leader links its COMMIT's pending parts to stage_ names and syncs the directory before the marker is
 * written: src/replica.c). A power loss undoes it (OP_LINK: the new name is unlinked; the file stays under its other names and
 * keeps its data). Recording the source path lets tear mode keep per-link ordering so undoing link(a, l) forces a later
 * unlink(a) to be undone too. */
static int do_link(int ofd, const char *a, int nfd, const char *b, int flags)
{
    char pa[PATH_MAX] = "", pb[PATH_MAX];
    path_of_at(nfd, b, pb);
    if (!tracked(pb))
        return (int)syscall(SYS_linkat, ofd, a, nfd, b, flags);
    if (a && a[0]) {
        path_of_at(ofd, a, pa);
    } else if ((flags & AT_EMPTY_PATH) && ofd >= 0) {
        char linkfd[64];
        snprintf(linkfd, sizeof linkfd, "/proc/self/fd/%d", ofd);
        ssize_t n = readlink(linkfd, pa, sizeof pa - 1);
        pa[n > 0 ? n : 0] = '\0';
    }
    pthread_mutex_lock(&lock);
    maybe_crash();
    int r = (int)syscall(SYS_linkat, ofd, a, nfd, b, flags);
    if (r == 0)
        add_dirop(OP_LINK, pb, pa[0] ? pa : NULL, NULL);
    pthread_mutex_unlock(&lock);
    return r;
}

int link(const char *a, const char *b) { return do_link(AT_FDCWD, a, AT_FDCWD, b, 0); }
int linkat(int ofd, const char *a, int nfd, const char *b, int flags) { return do_link(ofd, a, nfd, b, flags); }
int unlinkat(int dirfd, const char *name, int flags) { return do_unlink(dirfd, name, flags, true); }

int mkdir(const char *p, mode_t mode)
{
    char a[PATH_MAX];
    path_of_at(AT_FDCWD, p, a);
    if (!tracked(a))
        return real_mkdir(p, mode);
    pthread_mutex_lock(&lock);
    maybe_crash();
    int r = real_mkdir(p, mode);
    if (r == 0)
        add_dirop(OP_MKDIR, a, NULL, NULL);
    pthread_mutex_unlock(&lock);
    return r;
}

int mkdirat(int dirfd, const char *p, mode_t mode)
{
    char a[PATH_MAX];
    path_of_at(dirfd, p, a);
    if (!tracked(a))
        return real_mkdirat(dirfd, p, mode);
    pthread_mutex_lock(&lock);
    maybe_crash();
    int r = real_mkdirat(dirfd, p, mode);
    if (r == 0)
        add_dirop(OP_MKDIR, a, NULL, NULL);
    pthread_mutex_unlock(&lock);
    return r;
}

/* A call that fails changed nothing on a real disk, so what the shim keeps for a power loss is committed only when the
 * call returned (round 16, VERIFY15: a failed ftruncate on an O_RDONLY descriptor zeroed durable bytes in the zero mode;
 * round 14 had the same for open(O_TRUNC)). The old sectors keep_old reads must be read before the call; they are
 * dropped again when it failed (they only ever make a region come back as it was, but a failed call has no region). */
int ftruncate(int fd, off_t len)
{
    if (!fd_tracked(fd) || md_mode)
        return real_ftruncate(fd, len);
    pthread_mutex_lock(&lock);
    maybe_crash();
    file *f = file_of_fd(fd);
    const bool cut = f && len >= 0 && len < f->durable; /* cutting durable data, unsynced */
    const off_t durable = f ? f->durable : 0;
    const size_t nold = f ? f->nold : 0;
    if (cut)
        keep_old(f, fd, len, durable);
    int r = real_ftruncate(fd, len);
    if (cut && r != 0) {
        f->nold = nold;
    } else if (cut && rewrite_zero) {
        dirty_add(f, len, durable - len);
    }
    pthread_mutex_unlock(&lock);
    return r;
}

int ftruncate64(int fd, off_t len) __attribute__((alias("ftruncate")));

/* a duplicate of a tracked descriptor is the same open file: its fsync makes the file durable (the Raft log hands
 * duplicates of its segments to a worker thread to sync) */
static void dup_note(int from, int to)
{
    if (to < 0 || to >= MAX_FDS || from < 0 || from >= MAX_FDS || to == from)
        return;
    pthread_mutex_lock(&lock);
    if (fdpath[from])
        fd_set_locked(to, fdpath[from], fddev[from], fdino[from]);
    else
        fd_clear_locked(to);
    pthread_mutex_unlock(&lock);
}

int dup(int fd)
{
    int r = real_dup(fd);
    dup_note(fd, r);
    return r;
}

int dup2(int fd, int to)
{
    int r = real_dup2(fd, to);
    dup_note(fd, r);
    return r;
}

int dup3(int fd, int to, int flags)
{
    int r = real_dup3(fd, to, flags);
    dup_note(fd, r);
    return r;
}

int fcntl(int fd, int cmd, ...)
{
    va_list ap;
    va_start(ap, cmd);
    void *arg = va_arg(ap, void *); /* every command takes at most one int, long or pointer */
    va_end(ap);
    int r = real_fcntl(fd, cmd, arg);
    if (r >= 0 && (cmd == F_DUPFD || cmd == F_DUPFD_CLOEXEC))
        dup_note(fd, r);
    return r;
}

/* The close of a tracked descriptor of a regular file with no name left frees its inode, unless another tracked descriptor
 * holds it: the record a write through it re-made after a durable unlink (file_of_fd) goes with it. */
int close(int fd)
{
    if (fd >= 0 && fd < MAX_FDS && fdpath[fd]) {
        struct stat st;
        bool gone = fstat(fd, &st) == 0 && S_ISREG(st.st_mode) && st.st_nlink == 0;
        int64_t wal_t0 = 0;
        int wal_slot = wal_io_enter(fd, &wal_t0);
        pthread_mutex_lock(&lock);
        fd_clear_locked(fd);
        for (int k = 0; gone && k < max_fd; k++)
            if (fdpath[k] && fddev[k] == st.st_dev && fdino[k] == st.st_ino)
                gone = false;
        if (gone)
            record_drop(st.st_dev, st.st_ino);
        wal_io_leave_locked(wal_slot, wal_t0, wal_t0 ? crash_mono_ns() : 0);
        pthread_mutex_unlock(&lock);
    }
    return real_close(fd);
}
