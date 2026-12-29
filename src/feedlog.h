/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Step F2 of the change feed (docs/design-cdc.md "F2 to F7 as built"): direct commits, drops and retention changes in
 * the log. See feedlog.c for the protocol and its crash cases.
 */
#ifndef TSDB_FEEDLOG_H
#define TSDB_FEEDLOG_H

#include <stdatomic.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

struct eng;
struct part;
struct mk;

/* A direct commit of this thread, told to parts_commit through cur_feed_commit while `armed` (a flush that the same
 * large write runs first commits parts too, and is none). Made by feed_write_begin. */
typedef struct feed_commit {
    bool armed;
    uint8_t op;      /* enum mk_op */
    uint32_t series; /* REPLACE, DELETE: the series (a local id) and the range [lo, hi) */
    int64_t lo, hi;
    /* from here filled by feed_commit_prepare .. feed_commit_append */
    uint64_t log_at; /* L: a number at or below the marker's; in the links' names */
    size_t nlinks;   /* the last nlinks parts of the commit hold rows and have a link */
    char (*links)[128];
    struct mk *mks;
    uint8_t **files;
    size_t nmks;
} feed_commit;

extern __thread feed_commit *cur_feed_commit;

/* f<L, 16 hex digits>_<part name>: a hard link to a part a direct commit published. A merge or a drop that retires the
 * part leaves the link, so the reader finds the commit's rows for as long as the marker's segment is retained. */
void feed_link_name(char *buf, size_t cap, uint64_t log_at, const char *part_name);
bool feed_link_file(const char *name, uint64_t *log_at, const char **part_name);

/* parts_commit's two steps, publish_lock held: links and the markers (before the intent), then, once the renames are
 * durable and before the intent's unlink, the markers in the log and durable. A failure of the second fails the
 * engine: the next open appends them. */
int feed_commit_prepare(struct eng *db, struct part **ps, size_t n, feed_commit *fc);
int feed_commit_log(struct eng *db, feed_commit *fc);
void feed_commit_abort(struct eng *db, feed_commit *fc); /* nothing was committed: the links go */
void feed_commit_free(feed_commit *fc); /* its memory alone: the engine failed, and the files are the next open's */

/* feed_rw: read by large writes and retention changes, written by an enable, a disable, and a drop with the feed on.
 * Outermost of the engine's locks (above flush_lock and the fences). feed_on does not change while it is held. */
void feed_rw_init(struct eng *db);
void feed_rw_destroy(struct eng *db);
void feed_rdlock(struct eng *db);
void feed_wrlock(struct eng *db);
void feed_rwunlock(struct eng *db);
/* A large write from before its fence to after it: takes feed_rw and, with the feed on, makes fc the thread's commit.
 * Not for a replicated leader or a replica (a cluster volume has no feed). feed_write_end takes what begin returned. */
bool feed_write_begin(struct eng *db, feed_commit *fc, uint8_t op, uint32_t series, int64_t lo, int64_t hi);
void feed_write_end(struct eng *db, bool begun);
static inline void feed_write_arm(bool on) { if (cur_feed_commit) cur_feed_commit->armed = on; }

/* tsdb_drop_before with the feed on: flushes and logs the DROP marker (flush_lock and feed_rw held). */
int feed_drop_marker(struct eng *db, int64_t ts);
/* The RETENTION marker, before its record (flush_lock and ret_lock held). */
int feed_retention_marker(struct eng *db, uint32_t series, int64_t limit_ms, uint64_t record_off);

/* The open. An insert's intent with a feed line that was rolled forward is kept until its marker is in the log; the
 * replay notes the markers of the segments it reads; feed_open_finish does what a crash left undone. */
int feed_note_intent(struct eng *db, const char *file, const feed_commit *fc, char (*fin)[128], size_t n);
/* The feed line of an intent (its last before `end`), written and read. */
int feed_line_write(char *buf, size_t cap, const feed_commit *fc);
bool feed_line_parse(const char *line, size_t nparts, feed_commit *fc);
int feed_note_marker(struct eng *db, uint64_t seq, const uint8_t *payload, size_t n);
int feed_open_finish(struct eng *db);
void feed_replay_free(struct eng *db);
bool feed_replay_pending(const struct eng *db); /* the open has something to redo: no segment is sealed before that */
bool feed_links_there(struct eng *db, const feed_commit *fc, char (*fin)[128], size_t n);
void wal_open_retire(struct eng *db); /* memtable.c: seals the segments that waited for it */
int wal_seal_markers(struct eng *db); /* memtable.c: the active segment, when it holds markers alone */
void feed_note_first(struct eng *db, uint64_t first); /* the first number still in a wal_ segment */

/* The links that a marker's payload names (a COMMIT's; none otherwise): the bytes that only they hold (the part was
 * merged away or dropped), and with `unlink` they go (the cleaner, after its floor is durable). */
uint64_t feed_marker_links(struct eng *db, uint64_t marker_fno, const uint8_t *payload, size_t n, bool unlink);

/* Planted bugs (tests/test_feed.c --mutant NAME, each must fail it). */
enum { FL_MUT_NONE = 0, FL_MUT_NO_RECOVER, FL_MUT_INTENT_EARLY, FL_MUT_NO_LINK, FL_MUT_NO_DROP_REDO, FL_MUT_NO_RET_REDO,
       FL_MUT_DROP_ALL, FL_MUT_NO_ORPHANS, FL_MUT_TWICE, FL_MUT_SEGMENT_FIRST, FL_MUT_SEAL_FIRST, FL_MUT_LINKLESS,
       FL_MUT_KEEP_EMPTY, FL_MUT_NO_SEAL, FL_MUT_RELOG_SAME, FL_MUT_RELOG_LATE, FL_MUT_LINKS_CACHED,
       FL_MUT_GONE_COUNTED };
extern int feedlog_test_mutant;
extern void (*feedlog_test_hook)(void); /* tests: a commit's marker is durable, its parts are not listed yet; a re-log has
                                           renamed a new segment over the old one */

/* The reader (feedread.c). feed_read_wake: wal_durable moved on. feed_volume_ref: the engine of a volume, referenced;
 * NULL while it is quiesced (volumes.c). */
struct tsdb;
struct tsdb_feed;
void feed_read_wake(void);
struct eng *feed_volume_ref(struct tsdb *t, uint32_t volume);
void feed_volume_unref(struct eng **e);
enum { FR_MUT_NONE = 0, FR_MUT_NOT_DURABLE, FR_MUT_NO_FLOOR, FR_MUT_NO_CHECK, FR_MUT_NO_ID, FR_MUT_NO_REREAD,
       FR_MUT_NOW_EARLY, FR_MUT_UNKNOWN_NOW, FR_MUT_TURN, FR_MUT_HOG, FR_MUT_NO_VCHECK, FR_MUT_LATE_FIRST,
       FR_MUT_END_GROUP };
extern int feedread_test_mutant;
extern _Atomic size_t feedread_test_max_cap;
extern _Atomic uint64_t feedread_test_short_eof; /* tests: simulate NFS stale EOF on this seq until reopened */
extern void (*feedread_test_hook)(void); /* tests: a segment has no further record, later ones not yet looked for */

#endif
