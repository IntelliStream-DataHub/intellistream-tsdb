/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * FNO: the durable bound of the WAL record numbers (`fno`, design-cdc.md 2.1), one file per volume.
 *
 * Numbers never go back across opens, whatever was removed in between: a segment unlinked after its flush, a
 * part retired by retention, an empty merge output dropped. The bound cannot live in MANIFEST: it is one copy
 * rewritten in place without a sync, so a power loss during any later rewrite tears it, and the writer would
 * then either fail the open or lose the bound. FNO is two slots, each on a page of its own (a torn write
 * reaches one page), each holding magic, `fno_next`, a generation and a checksum. A store overwrites the slot
 * with the older generation and syncs it; a slot torn by a power loss leaves the other, which holds the value
 * before it, and nothing relied on the newer value before its sync. The file is made at its full size, so a
 * store never allocates.
 *
 * Who needs what: before a WAL segment is unlinked (after its flush, after its replay at open, the empty
 * segment at close) FNO must hold at least the number that ends that segment (fno_require). At a clean close
 * it holds the exact next number. At open the next number is the largest of the valid slot, the end of every
 * valid record in every segment and 1 + the largest fno_hi of a part (never alone: a part range covers rows,
 * not markers). One bad slot is a torn store; both bad, or no file in a format-9 volume, fails the open.
 * Followers never read FNO. A failed store is fail-stop, ENOSPC too (a retried sync proves nothing).
 *
 * The same file keeps the floors of two other kinds of number: a part's block numbers and the numbers of the WAL
 * segments. Both are in file names (p<partition>_<block>_<block>_<level>.part, wal_<segment>.log), and an open used to
 * count them from the files it found, so a drop of the newest parts made them go back, and a name that others still knew
 * was given to new data: a follower went on answering with the dropped part it had open under that name, or with the
 * rows of a segment long gone; the recovery of a settle took an old settled_ file for its own. With the floors a name is
 * used once:
 *  - blocks (block_take, the only place that hands them out): before a file can have a number, FNO holds a floor above
 *    it. The floor is stored FNO_BLOCK_LEAD ahead, so one sync serves that many parts; an open starts at the floor, so a
 *    crash leaves a gap, never a repeat. A writer's clean close stores the exact next number.
 *  - segments (fno_require's second number): in the store that must come before a segment goes anyway. Exact, no lead.
 *    Only a writer's open starts at it: the segment numbers of a replica are its leader's.
 *  - an open that begins above what FNO says stores that at once (fno_open_floors): what told it so, a file's name, a
 *    slot that is damaged or the engine before a reopen, need not be there at the next one. It leaves the floors in both
 *    slots, and no further apart than what an open skips after a damaged slot (FNO_SEQ_BELT).
 * They are an extension of the slot, in the same disk sector. Releases before it (0.13.0) read the first 32 bytes of a
 * slot alone and write the rest as zeros, which means "no floor is known" here: the other slot may still have one, and
 * load_parts counts the names of the files that are not listed any more. An extension that is there and does not hold
 * together makes the slot a bad one.
 */
#include "internal.h"
#include "ondisk.h"

#include <errno.h>
#include <stdlib.h>
#include <string.h>
#include <fcntl.h>
#include <inttypes.h>
#include <stdio.h>
#include <unistd.h>

/* tests: numbers go back at an open as they did before the floors, for what must hold on the directories of older releases
 * (an RSTATE that names a block number an open hands out again: tests/test_replica.c) */
bool eng_test_no_floors;

#define FNO_PAGE 4096
#define FNO_VERSION 1u
#define FNO_MAGIC 0x314f4e4642445354ull /* "TSDBFNO1" little endian */

#define FNO_EXT_MAGIC 0x31524c4642445354ull /* "TSDBFLR1" little endian */
#define FNO_BLOCK_LEAD 4096u /* parts that one store of the block floor is good for */

typedef struct fno_slot {
    uint64_t magic, next, gen, hash;
} fno_slot;

/* right behind the slot: both lie in one 512-byte sector, so a torn write does not leave one new and the other old */
typedef struct fno_ext {
    uint64_t magic, block, seq, gen, hash; /* every block (segment) number below `block` (`seq`) may have been used */
} fno_ext;

typedef struct fno_val fno_val;

static void slot_fill(uint8_t *page, const fno_val *v)
{
    fno_slot s = {FNO_MAGIC, v->next, v->gen, 0};
    s.hash = xxh64(&s, offsetof(fno_slot, hash), 0);
    memset(page, 0, FNO_PAGE);
    size_t ext_off = sizeof s;
    memcpy(page, &s, ext_off);
    if (v->block || v->seq) {
        fno_ext x = {FNO_EXT_MAGIC, v->block, v->seq, v->gen, 0};
        x.hash = xxh64(&x, offsetof(fno_ext, hash), 0);
        memcpy(page + ext_off, &x, sizeof x);
    }
}

static bool slot_parse(const uint8_t *page, fno_val *v)
{
    static const fno_ext none;
    fno_slot s;
    fno_ext x;
    size_t ext_off = sizeof s;
    memcpy(&s, page, ext_off);
    memcpy(&x, page + ext_off, sizeof x);
    if (s.magic != FNO_MAGIC || s.hash != xxh64(&s, offsetof(fno_slot, hash), 0) || s.next == 0)
        return false;
    *v = (fno_val){.next = s.next, .gen = s.gen};
    if (memcmp(&x, &none, sizeof x) == 0) /* written by a release that knows no floors */
        return true;
    if (x.magic != FNO_EXT_MAGIC || x.hash != xxh64(&x, offsetof(fno_ext, hash), 0) || x.gen != s.gen ||
        x.block >= FNO_BOUND_MAX || x.seq >= FNO_SEQ_MAX)
        return false;
    v->block = x.block;
    v->seq = x.seq;
    return true;
}

static bool slot_other_version(const uint8_t *page, unsigned *ver_out)
{
    if (memcmp(page, "TSDBFNO", 7) != 0 || page[7] < '0' || page[7] > '9' ||
        (unsigned)(page[7] - '0') == FNO_VERSION)
        return false;
    fno_slot s;
    memcpy(&s, page, sizeof s);
    if (s.hash != xxh64(&s, offsetof(fno_slot, hash), 0))
        return false;
    if (ver_out)
        *ver_out = (unsigned)(page[7] - '0');
    return true;
}

int fno_check_version(const char *path, unsigned *got_ver, unsigned *want_ver)
{
    if (!path || !*path)
        return 0;
    int fd = open(path, O_RDONLY | O_NOFOLLOW | O_CLOEXEC);
    if (fd < 0)
        return 0;
    uint8_t pages[2 * FNO_PAGE];
    memset(pages, 0, sizeof pages);
    size_t got = 0;
    while (got < sizeof pages) {
        ssize_t r = pread(fd, pages + got, sizeof pages - got, (off_t)got);
        if (r < 0 && errno == EINTR)
            continue;
        if (r <= 0)
            break;
        got += (size_t)r;
    }
    close(fd);
    for (int i = 0; i < 2; i++) {
        unsigned ver = 0;
        if (got >= (size_t)i * FNO_PAGE + sizeof(fno_slot) && slot_other_version(pages + (size_t)i * FNO_PAGE, &ver)) {
            if (got_ver)
                *got_ver = ver;
            if (want_ver)
                *want_ver = FNO_VERSION;
            return 1;
        }
    }
    return 0;
}

/* Makes FNO in the directory (new database, new volume, upgrade) with both slots valid and `next` in them,
 * synced with its directory when sync is set. An existing file is left as it is. */
int fno_create(int dirfd, uint64_t next, bool sync)
{
    int fd = openat(dirfd, FNO_FILE ".tmp", O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
    if (fd < 0)
        return TSDB_ERR_IO;
    uint8_t *pages = calloc(2, FNO_PAGE);
    if (!pages) {
        close(fd);
        return TSDB_ERR_NOMEM;
    }
    slot_fill(pages, &(fno_val){.next = next, .gen = 1});
    slot_fill(pages + FNO_PAGE, &(fno_val){.next = next, .gen = 0});
    bool ok = pwrite(fd, pages, 2 * FNO_PAGE, 0) == 2 * FNO_PAGE && (!sync || tsdb_fsync(fd) == 0);
    free(pages);
    close(fd);
    if (!ok || renameat(dirfd, FNO_FILE ".tmp", dirfd, FNO_FILE) != 0)
        return TSDB_ERR_IO;
    return !sync || tsdb_fsync(dirfd) == 0 ? 0 : TSDB_ERR_IO;
}

/* One page of FNO as the file holds it (tests build files with a chosen slot, torn or not), without floors: as a release
 * before them wrote it. */
void fno_slot_page(uint8_t *page, uint64_t next, uint64_t gen)
{
    slot_fill(page, &(fno_val){.next = next, .gen = gen});
}

/* Whether the directory has an FNO file whose two slots are both valid (an upgrade that died after making it, and
 * runs again, keeps it; any other file is made anew). */
bool fno_file_intact(int dirfd)
{
    uint8_t pages[2 * FNO_PAGE];
    int fd = openat(dirfd, FNO_FILE, O_RDONLY | O_CLOEXEC);
    if (fd < 0)
        return false;
    ssize_t r = pread(fd, pages, sizeof pages, 0);
    close(fd);
    fno_val v;
    return r == (ssize_t)sizeof pages && slot_parse(pages, &v) && slot_parse(pages + FNO_PAGE, &v);
}

/* Read-only inspect of FNO in dirfd: returns 0 with the higher valid generation's `next` and whether one slot was torn,
 * TSDB_ERR_NOTFOUND when missing, TSDB_ERR_CORRUPT when neither slot parses, or TSDB_ERR_IO on I/O error. */
int fno_peek(int dirfd, uint64_t *next_out, bool *torn_out)
{
    uint8_t pages[2 * FNO_PAGE];
    int fd = openat(dirfd, FNO_FILE, O_RDONLY | O_CLOEXEC);
    if (fd < 0)
        return errno == ENOENT ? TSDB_ERR_NOTFOUND : TSDB_ERR_IO;
    size_t got = 0;
    while (got < sizeof pages) {
        ssize_t r = pread(fd, pages + got, sizeof pages - got, (off_t)got);
        if (r < 0 && errno == EINTR)
            continue;
        if (r < 0) {
            close(fd);
            return TSDB_ERR_IO;
        }
        if (r == 0)
            break;
        got += (size_t)r;
    }
    close(fd);
    if (got < sizeof pages)
        memset(pages + got, 0, sizeof pages - got);
    fno_val v[2] = {{0}, {0}};
    bool ok[2] = {slot_parse(pages, &v[0]), slot_parse(pages + FNO_PAGE, &v[1])};
    if (!ok[0] && !ok[1])
        return TSDB_ERR_CORRUPT;
    int best = !ok[0] || (ok[1] && v[1].gen > v[0].gen) ? 1 : 0;
    if (next_out)
        *next_out = v[best].next;
    if (torn_out)
        *torn_out = !(ok[0] && ok[1]);
    return 0;
}

/* Reads FNO: *next is the valid slot with the higher generation; its floors go into db->fno_block and db->fno_seq (0:
 * none known). A release before the floors wrote that slot without any: then the other slot's, which are too low at worst.
 * *slot is the one to keep: the next store overwrites the other.
 * TSDB_ERR_NOTFOUND: no file. TSDB_ERR_CORRUPT: both slots bad (logged). *torn: one slot was bad, the other valid. */
int fno_load(eng *db, uint64_t *next, uint64_t *gen, int *slot, bool *torn)
{
    uint8_t pages[2 * FNO_PAGE];
    int fd = openat(db->dirfd, FNO_FILE, O_RDWR | O_CLOEXEC);
    if (fd < 0)
        return errno == ENOENT ? TSDB_ERR_NOTFOUND : TSDB_ERR_IO;
    if (db->opt.fsync && ondisk_file(fd, FNO_FILE) != 0) { /* the next store overwrites the other slot: is this one there? */
        close(fd);
        return TSDB_ERR_IO;
    }
    size_t got = 0;
    while (got < sizeof pages) {
        ssize_t r = pread(fd, pages + got, sizeof pages - got, (off_t)got);
        if (r < 0 && errno == EINTR)
            continue;
        if (r <= 0)
            break;
        got += (size_t)r;
    }
    if (got < sizeof pages)
        memset(pages + got, 0, sizeof pages - got); /* a short file: the slots it lacks are bad */
    for (int i = 0; i < 2; i++) {
        unsigned bad_ver = 0;
        if (got >= (size_t)i * FNO_PAGE + sizeof(fno_slot) &&
            slot_other_version(pages + (size_t)i * FNO_PAGE, &bad_ver)) {
            close(fd);
            fprintf(stderr,
                    "tsdb: %s/%s: version %u, this build reads %u — this release needs a maintenance window: see its "
                    "CHANGELOG (docs/release.md)\n",
                    db->dir, FNO_FILE, bad_ver, FNO_VERSION);
            return TSDB_ERR_CORRUPT;
        }
    }
    fno_val v[2] = {{0}, {0}}; /* (a bad slot is left as it is here) */
    bool ok[2] = {slot_parse(pages, &v[0]), slot_parse(pages + FNO_PAGE, &v[1])};
    if (!ok[0] && !ok[1]) {
        close(fd);
        fprintf(stderr, "tsdb: FNO has no valid slot: the numbers of the log cannot be bounded, the open fails "
                        "(restore FNO from a backup, or export the data with a reader)\n");
        return TSDB_ERR_CORRUPT;
    }
    int best = !ok[0] || (ok[1] && v[1].gen > v[0].gen) ? 1 : 0;
    *next = v[best].next;
    *gen = v[best].gen;
    const bool older = v[best].block == 0 && v[best].seq == 0 && ok[1 - best] && eng_test_mutant != MUT_FLOOR_ONESLOT;
    const fno_val *floors = &v[older ? 1 - best : best];
    atomic_store(&db->fno_block, eng_test_no_floors ? 0 : floors->block);
    atomic_store(&db->fno_seq, eng_test_no_floors ? 0 : floors->seq);
    /* The slot that holds the only floors stays until the other has them as well: were it overwritten first, that one store
     * would be all there is of them. Its `next` is an older one, and that is safe: should the other slot be found damaged,
     * the numbers skip ahead (FNO_BELT). But not where they lie further apart than that skip, as after a damaged slot in a
     * release without floors: then the newest `next` stays, and the floors rest for one store on what a store always rests
     * on, that a disk writes the one sector it lies in whole or not at all. */
    const bool near = v[best].next <= v[1 - best].next || v[best].next - v[1 - best].next <= FNO_BELT ||
                      eng_test_mutant == MUT_FLOOR_FARSLOT;
    *slot = older && (floors->block || floors->seq) && near && eng_test_mutant != MUT_FLOOR_KEEPNEWEST ? 1 - best : best;
    *torn = !(ok[0] && ok[1]);
    memcpy(db->fno_slots, v, sizeof v);
    if (db->fno_fd >= 0)
        close(db->fno_fd);
    db->fno_fd = fd;
    return 0;
}

/* One store: the slot of the older generation is overwritten and synced. fno_lock held. A failure fails the engine. */
static int fno_store(eng *db, uint64_t next, uint64_t block, uint64_t seq)
{
    /* A thread that waited for fno_lock while another's store failed must not try again: the second sync can return 0
     * without the data on disk, and the caller would remove a segment, or name a part, on the strength of it. */
    if (eng_check(db) && eng_test_mutant != MUT_FLOOR_AFTERFAIL)
        return TSDB_ERR_IO;
    uint8_t page[FNO_PAGE];
    int target = 1 - db->fno_slot; /* the older generation */
    if (eng_test_no_floors)
        block = seq = 0;
    if (next >= FNO_BOUND_MAX || block >= FNO_BOUND_MAX || seq >= FNO_SEQ_MAX) {
        /* no open takes such a slot (slot_parse, wal_open_numbers): stored twice, it would leave a volume that never opens
         * again */
        fprintf(stderr, "tsdb: %s: the numbers of the log (%" PRIu64 "), of the parts (%" PRIu64 ") or of the WAL segments (%"
                        PRIu64 ") are at their limit: export the data and import it into a new database\n", db->dir, next,
                block, seq);
        eng_fail(db, "FNO: numbers at their limit", ERANGE);
        return TSDB_ERR_IO;
    }
    const fno_val v = {.next = next, .gen = db->fno_gen + 1, .block = block, .seq = seq};
    slot_fill(page, &v);
    errno = 0;
    ssize_t w = pwrite(db->fno_fd, page, FNO_PAGE, (off_t)target * FNO_PAGE);
    int err = w == FNO_PAGE ? 0 : (w >= 0 ? ENOSPC : errno);
    if (err == 0 && db->opt.fsync && tsdb_fdatasync(db->fno_fd) != 0)
        err = errno ? errno : EIO;
    if (err) {
        eng_fail(db, "FNO write", err);
        return TSDB_ERR_IO;
    }
    db->fno_slot = target;
    db->fno_slots[target] = v;
    db->fno_gen++;
    atomic_store_explicit(&db->fno_durable, next, memory_order_release);
    atomic_store_explicit(&db->fno_block, block, memory_order_release);
    atomic_store_explicit(&db->fno_seq, seq, memory_order_release);
    atomic_fetch_add_explicit(&db->st_fno_syncs, 1, memory_order_relaxed);
    return 0;
}

/* FNO holds at least `v` once this returns 0, and `seq` as the floor of the segment numbers: what must be durable before
 * the segment seq - 1, whose records end at v, goes (0: no segment goes, or it is a replica's, numbered by its leader).
 * Nothing in an engine that has no numbers of its own (a follower). A failure fails the engine. */
int fno_require(eng *db, uint64_t v, uint64_t seq)
{
    if (eng_test_no_floors || eng_test_mutant == MUT_FLOOR_NOSEQ) /* planted: a segment goes, its number is not kept */
        seq = 0;
    if (!db->fno_ready ||
        (v <= atomic_load_explicit(&db->fno_durable, memory_order_acquire) &&
         seq <= atomic_load_explicit(&db->fno_seq, memory_order_acquire)) ||
        eng_test_mutant == MUT_FNO_NOSYNC) /* planted: a segment goes without FNO holding its end (tests/test_fno.c) */
        return 0;
    pthread_mutex_lock(&db->fno_lock);
    int rc = 0;
    if (v > db->fno_durable || seq > db->fno_seq)
        rc = fno_store(db, MAX(v, db->fno_durable), db->fno_block, MAX(seq, db->fno_seq));
    pthread_mutex_unlock(&db->fno_lock);
    return rc;
}

static bool has_floors(const fno_val *v) { return v->block || v->seq; }

bool fno_floors_in_both(const eng *db) { return has_floors(&db->fno_slots[0]) && has_floors(&db->fno_slots[1]); }

/* Whether an open that finds the slot of the last store damaged could not go by the other one: that has no floors although
 * some are known, or one of its numbers lies further back than such an open skips. fno_lock held. */
static bool slot_behind(const eng *db)
{
    const fno_val *last = &db->fno_slots[db->fno_slot], *other = &db->fno_slots[1 - db->fno_slot];
    if (!has_floors(other) && (db->fno_block || db->fno_seq))
        return eng_test_mutant != MUT_FLOOR_ONECOPY;
    return (last->next > other->next + FNO_BELT || last->block > other->block + FNO_BELT ||
            last->seq > other->seq + FNO_SEQ_BELT) && eng_test_mutant != MUT_FLOOR_BEHIND;
}

/* An open has its numbers (wal_open_numbers, and wal_open's own: `seq` is that of its new WAL segment, 0 for a replica):
 * whatever FNO does not say of them yet is stored before the open removes or names anything. They can lie above FNO's
 * because of
 *  - the name or the content of a file on disk (after a kill, or a release that knew no floors): a drop may take it, and a
 *    session that only drops stores nothing else;
 *  - a damaged slot: the next store overwrites it, and then nobody could tell any more that the numbers skipped ahead;
 *  - an engine that knew more than the disk does after an outage (eng_reopen).
 * And both slots get them, by a second store where that takes one (slot_behind). A slot without floors: with the other one
 * damaged the next open would have the names on disk to go by, and a session that stores nothing itself can remove the last
 * of them. A slot that is far behind: the storage went back, as to an old snapshot, and the engine before the reopen told
 * the numbers. It is asked of what the slots hold, so an open after a power cut between the two stores makes the second.
 * After feed_open_numbers, which wants its FEED on disk before FNO is written, and after the checks that can refuse the
 * open (open_check_records). A failure fails the engine.
 *
 * Only now is the engine fno_ready. An open that is refused before (a damaged segment, a full disk) leaves FNO as it was,
 * damaged slot included, and every old file with a number in its name: the next open has to find out the same things. */
int fno_open_floors(eng *db, uint64_t seq)
{
    const uint64_t block = atomic_load(&db->next_block); /* (1 is where a new directory starts: no floor to store) */
    int rc = 0;
    if (!eng_test_no_floors && eng_test_mutant != MUT_FLOOR_NOOPEN && eng_test_mutant != MUT_FNO_NOSYNC) {
        pthread_mutex_lock(&db->fno_lock);
        const uint64_t next = db->fno_torn_open ? MAX(db->fno_next, db->fno_durable) : db->fno_durable;
        bool store = db->fno_torn_open || block > MAX(db->fno_block, 1) || seq > MAX(db->fno_seq, 1);
        while (rc == 0 && (store || slot_behind(db))) {
            rc = fno_store(db, next, MAX(block, db->fno_block), MAX(seq, db->fno_seq));
            store = false;
        }
        pthread_mutex_unlock(&db->fno_lock);
    }
    db->fno_ready = rc == 0;
    return rc;
}

/* Hands out n block numbers, *first the lowest: the one place that does, so that no part's name is ever used twice in a
 * directory. The floor in FNO lies above them before this returns, and so before a file can have such a number. The
 * numbers are gone whatever the caller does with them. Not before the open has its numbers (fno_open_floors). A failure
 * fails the engine. */
int block_take(eng *db, uint64_t n, uint64_t *first)
{
    *first = 0;
    if (!db->fno_ready) { /* a bug: these numbers may have been used before */
        eng_fail(db, "a block number before the open had its numbers", EINVAL);
        return TSDB_ERR_IO;
    }
    uint64_t b = atomic_fetch_add(&db->next_block, n), end = b + n;
    *first = b;
    const uint64_t off = eng_test_mutant == MUT_FLOOR_OFFONE; /* planted: the number at the floor taken for one below it */
    if (end <= atomic_load_explicit(&db->fno_block, memory_order_acquire) + off || eng_test_mutant == MUT_FLOOR_NOBLOCK ||
        eng_test_no_floors)
        return 0;
    pthread_mutex_lock(&db->fno_lock);
    int rc = 0;
    if (end > db->fno_block) /* the same `next`: a replica's must not pass the end of its log */
        rc = fno_store(db, db->fno_durable, end + FNO_BLOCK_LEAD, db->fno_seq);
    pthread_mutex_unlock(&db->fno_lock);
    return rc;
}

/* A writer's clean close, after everything that could take a block number: FNO holds the exact next number of the log
 * (`v`) and of the blocks, so that a clean restart leaves no gap, and `seq` as in fno_require. This alone lowers the block
 * floor, by what no part has used. A failure fails the engine. */
int fno_close(eng *db, uint64_t v, uint64_t seq)
{
    /* An open that was refused before it had its numbers stores nothing: the slot it would overwrite may be the good one, or
     * a damaged one that the next open must see (a feed's new id depends on it: feed_open_numbers) */
    if (!db->fno_ready || eng_test_mutant == MUT_FNO_NOSYNC)
        return 0;
    pthread_mutex_lock(&db->fno_lock);
    int rc = 0;
    uint64_t block = eng_test_no_floors ? 0 : atomic_load(&db->next_block);
    if (v > db->fno_durable || seq > db->fno_seq || block != db->fno_block)
        rc = fno_store(db, MAX(v, db->fno_durable), block, MAX(seq, db->fno_seq));
    pthread_mutex_unlock(&db->fno_lock);
    return rc;
}
