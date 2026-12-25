/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * The follower's stage workers (server/stagepool.[ch]): one bounded pool per disk, so a disk that hangs fills only
 * its own pool. Stage workers that block in write or fdatasync on a dead disk (here: a job that does not return until
 * the test lets it) must leave the files of volumes on other disks staged and their FETCH unsuppressed.
 *
 * `--mutant onepool` shares one pool among all disks (what server/repld.c did before): the healthy disk's file is then
 * refused or stuck behind the hung one, and the test must fail.
 */
#include "stagepool.h"

#include <pthread.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

static int failures;

#define CHECK(cond)                                                                                                    \
    do {                                                                                                               \
        if (!(cond)) {                                                                                                 \
            fprintf(stderr, "%s:%d: CHECK failed: %s\n", __FILE__, __LINE__, #cond);                                   \
            failures++;                                                                                                \
        }                                                                                                              \
    } while (0)

static pthread_mutex_t mu = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t cv = PTHREAD_COND_INITIALIZER;
static int gate_open;          /* the hung disk answers again */
static int vgate[16];          /* the same, for one volume (tests after the first; under mu) */
static atomic_int ran_end[16]; /* jobs of the volume whose run returned */
static atomic_int ran[16];     /* jobs of the volume that started */
static atomic_int finished[16]; /* jobs of the volume whose done ran */
static atomic_int done_saw_inflight;

enum { A1 = 1, A2 = 2, B1 = 3 }; /* volumes 1 and 2 are on disk A (hung), 3 on disk B */

static void run(void *ctx, uint32_t volume, const char *name, const uint8_t *buf, size_t total)
{
    (void)ctx, (void)name, (void)buf, (void)total;
    atomic_fetch_add(&ran[volume], 1);
    if (volume != B1) { /* a write or fdatasync that does not return */
        pthread_mutex_lock(&mu);
        while (!gate_open && !vgate[volume])
            pthread_cond_wait(&cv, &mu);
        pthread_mutex_unlock(&mu);
    }
    atomic_fetch_add(&ran_end[volume], 1);
}

static void open_gate(uint32_t volume, int open)
{
    pthread_mutex_lock(&mu);
    vgate[volume] = open;
    pthread_cond_broadcast(&cv);
    pthread_mutex_unlock(&mu);
}

struct tag {
    uint32_t volume;
    char name[32];
};

static void done(void *ctx)
{
    struct tag *t = ctx;
    /* the volume is woken by this call: it must not find the job still in flight (its FETCH would stay off) */
    if (stagepool_inflight(t->volume, t->name))
        atomic_fetch_add(&done_saw_inflight, 1);
    atomic_fetch_add(&finished[t->volume], 1);
    free(t);
}

static const struct stagepool_ops OPS = {.run = run, .done = done};

static int put(const char *disk, uint32_t volume, size_t n)
{
    static int seq;
    struct tag *t = malloc(sizeof *t);
    t->volume = volume;
    snprintf(t->name, sizeof t->name, "p%u_%d_1_0.part", (unsigned)volume, ++seq);
    uint8_t *b = malloc(n);
    memset(b, 7, n);
    int rc = stagepool_enqueue(&OPS, disk, t, volume, t->name, b, n);
    if (rc != STAGEPOOL_QUEUED) {
        free(b); /* refused: the caller keeps the buffer and the context */
        free(t);
    }
    return rc;
}

static bool wait_for(atomic_int *v, int want, int ms)
{
    for (int i = 0; i < ms; i++) {
        if (atomic_load(v) >= want)
            return true;
        usleep(1000);
    }
    return atomic_load(v) >= want;
}

static double mono(void)
{
    struct timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
    return (double)t.tv_sec + (double)t.tv_nsec / 1e9;
}

typedef struct {
    const char *disk;
    uint32_t volume;
    size_t n;
    int rc;
    union { atomic_int done; uint64_t done_word_; };
} putter;

static void *put_main(void *arg)
{
    putter *p = arg;
    p->rc = put(p->disk, p->volume, p->n);
    atomic_store(&p->done, 1);
    return NULL;
}

static void test_disk_hang(void)
{
    stagepool_test_config(2, 3000, 4); /* 2 workers and 4 jobs per pool; a full pool is waited for 3 s */
    /* disk A: both workers hang, two more jobs queue behind them, the pool is full */
    CHECK(put("/disk/a", A1, 16) == STAGEPOOL_QUEUED);
    CHECK(put("/disk/a", A1, 16) == STAGEPOOL_QUEUED);
    CHECK(wait_for(&ran[A1], 2, 30000));
    CHECK(put("/disk/a", A2, 16) == STAGEPOOL_QUEUED);
    CHECK(put("/disk/a", A2, 16) == STAGEPOOL_QUEUED);
    CHECK(stagepool_inflight(A1, "p1_1_1_0.part")); /* the first file of volume 1 (seq 1) hangs in a worker */
    /* a fifth: waits for room, then is refused (never staged inline: the caller is the link thread) */
    double t0 = mono();
    CHECK(put("/disk/a", A2, 16) == STAGEPOOL_FULL);
    CHECK(mono() - t0 >= 2.5);
    /* a pool found full refuses at once for a while: the link thread is not held for every file of the dead disk */
    stagepool_test_config(2, 60000, 4); /* a refusal that is not at once would take a minute: the test gives it 20 s */
    putter held = {"/disk/a", A2, 16, -1, {0}};
    pthread_t hth;
    pthread_create(&hth, NULL, put_main, &held);
    CHECK(wait_for(&held.done, 1, 20000));
    CHECK(held.rc == STAGEPOOL_FULL);
    if (atomic_load(&held.done))
        pthread_join(hth, NULL);
    /* disk B, while A is still hung: its file is accepted, staged and done, and no longer in flight */
    if (put("/disk/b", B1, 16) == STAGEPOOL_QUEUED) {
        CHECK(wait_for(&finished[B1], 1, 30000));
        CHECK(atomic_load(&ran[B1]) == 1);
        CHECK(atomic_load(&done_saw_inflight) == 0);
        for (int i = 0; i < 5; i++) { /* and more of them, even with A still full */
            CHECK(put("/disk/b", B1, 16) == STAGEPOOL_QUEUED);
            CHECK(wait_for(&finished[B1], 2 + i, 30000));
        }
    } else {
        fprintf(stderr, "the healthy disk's file was refused while another disk is hung\n");
        failures++;
    }
    CHECK(atomic_load(&finished[A1]) == 0 && atomic_load(&finished[A2]) == 0);
    /* the disk answers again: everything A held runs out, drain returns, room is there again */
    pthread_mutex_lock(&mu);
    gate_open = 1;
    pthread_cond_broadcast(&cv);
    pthread_mutex_unlock(&mu);
    stagepool_drain_vol(A1);
    stagepool_drain_vol(A2);
    /* drain returns when the jobs are out of the lists; their done runs just after, on the worker */
    CHECK(wait_for(&finished[A1], 2, 30000));
    CHECK(wait_for(&finished[A2], 2, 30000));
    CHECK(atomic_load(&done_saw_inflight) == 0);
    stagepool_stop();
    /* a stopped pool starts again at the next file */
    CHECK(put("/disk/a", A1, 16) == STAGEPOOL_QUEUED);
    stagepool_drain_vol(A1);
    stagepool_stop();
    pthread_mutex_lock(&mu);
    gate_open = 0; /* the next tests gate their volumes one by one */
    pthread_mutex_unlock(&mu);
    printf("  a hung disk fills its own stage pool only\n");
}

enum { C1 = 5, C2 = 6, C3 = 7, C4 = 8, C5 = 9, C7 = 11, C8 = 12 }; /* the volumes below, each on its own disk */

/* A caller that waits for room gets it as soon as a job ends: it is queued long before its wait runs out (60 s; the
 * test waits for 20 s at most), and ends the wait with STAGEPOOL_QUEUED, not FULL. Mutant nosignal. */
static void test_room_comes(void)
{
    stagepool_test_config(1, 60000, 1);
    CHECK(put("/disk/c", C1, 16) == STAGEPOOL_QUEUED);
    CHECK(wait_for(&ran[C1], 1, 30000));
    putter p = {"/disk/c", C1, 16, -1, {0}};
    pthread_t th;
    pthread_create(&th, NULL, put_main, &p);
    usleep(200000); /* it is waiting for room by now (it only has to be there: the wait is a minute) */
    CHECK(!atomic_load(&p.done));
    open_gate(C1, 1); /* the running job ends: its slot is the waiter's */
    CHECK(wait_for(&p.done, 1, 20000));
    CHECK(p.rc == STAGEPOOL_QUEUED);
    stagepool_stop(); /* also ends a wait that was not answered */
    pthread_join(th, NULL);
    printf("  a caller that waits for room is let in when a job ends\n");
}

/* drain returns after the jobs that RUN are done, not only after the queued ones left the queue (repld_close closes
 * the engine right after it). Mutant drainactive. */
typedef struct {
    uint32_t volume;
    int ended_at_return;
    union { atomic_int done; uint64_t done_word_; };
} drainer;

static void *drain_main(void *arg)
{
    drainer *d = arg;
    stagepool_drain_vol(d->volume);
    d->ended_at_return = atomic_load(&ran_end[d->volume]);
    atomic_store(&d->done, 1);
    return NULL;
}

static void test_drain_running(void)
{
    stagepool_test_config(1, 100, 4);
    CHECK(put("/disk/d", C2, 16) == STAGEPOOL_QUEUED);
    CHECK(wait_for(&ran[C2], 1, 30000)); /* running, held on its gate */
    drainer d = {C2, -1, {0}};
    pthread_t th;
    pthread_create(&th, NULL, drain_main, &d);
    usleep(50000); /* lets a drain that does not wait return first (it is no bound for the right one) */
    open_gate(C2, 1);
    pthread_join(th, NULL);
    CHECK(d.ended_at_return == 1); /* the job had run out when drain returned */
    CHECK(wait_for(&finished[C2], 1, 30000));
    stagepool_stop();
    printf("  drain waits for the jobs that are running\n");
}

/* The bound on bytes: a file that does not fit beside the queued ones waits and is refused, the bytes come back when
 * the jobs end, and a file that cannot fit an empty pool is not this pool's refusal (the caller stages it itself).
 * Mutants nobytes, nogive. */
static void test_bytes(void)
{
    stagepool_test_config(1, 20, 100);
    stagepool_test_limits(100, 0);
    CHECK(put("/disk/e", C3, 60) == STAGEPOOL_QUEUED);
    CHECK(wait_for(&ran[C3], 1, 30000));
    CHECK(put("/disk/e", C3, 60) == STAGEPOOL_FULL); /* 120 bytes: no room, though 99 jobs are free */
    open_gate(C3, 1);
    CHECK(wait_for(&finished[C3], 1, 30000));
    stagepool_drain_vol(C3);
    CHECK(put("/disk/e", C3, 60) == STAGEPOOL_QUEUED); /* the bytes of the finished job are back */
    CHECK(wait_for(&finished[C3], 2, 30000));
    stagepool_drain_vol(C3);
    CHECK(put("/disk/e", C4, 200) == STAGEPOOL_NOPOOL); /* larger than the bound: the caller stages it */
    open_gate(C4, 1); /* (a mutant that queued it must not leave the stop waiting for it) */
    stagepool_stop();
    stagepool_test_limits(512u << 20, 10000);
    printf("  the pool is bounded in bytes, and gives them back\n");
}

/* A pool found full refuses at once for a while. The hold ends: after it, a file that waits for room is answered by
 * the end of a job and queued, not refused at once. No clock decides it: the hold is 30 ms and the test sleeps 300.
 * Mutant noexpire. */
static void test_full_hold(void)
{
    stagepool_test_config(1, 20, 1);
    stagepool_test_limits(0, 30);
    CHECK(put("/disk/f", C5, 16) == STAGEPOOL_QUEUED);
    CHECK(wait_for(&ran[C5], 1, 30000));
    CHECK(put("/disk/f", C5, 16) == STAGEPOOL_FULL); /* waited 20 ms in vain: found full, refuses for 30 ms */
    usleep(300000);                                   /* the hold is over (this sleep only has to be longer) */
    stagepool_test_config(1, 60000, 1);
    putter p = {"/disk/f", C5, 16, -1, {0}};
    pthread_t th;
    pthread_create(&th, NULL, put_main, &p);
    usleep(200000); /* it is waiting for room by now (it only has to be there: the wait is a minute) */
    CHECK(!atomic_load(&p.done));
    open_gate(C5, 1);
    CHECK(wait_for(&p.done, 1, 20000));
    CHECK(p.rc == STAGEPOOL_QUEUED); /* it waited and got in: an old hold would have refused it at once */
    stagepool_stop();
    pthread_join(th, NULL);
    stagepool_test_limits(0, 10000);
    printf("  a pool found full is refused at once only for a while\n");
}

/* A file that gets in clears "found full": the next wait for room is a wait, not an instant refusal (the hold here
 * is 10 minutes). Mutant noclear. */
static void test_full_cleared(void)
{
    stagepool_test_config(1, 20, 1);
    stagepool_test_limits(0, 600000);
    CHECK(put("/disk/g", C7, 16) == STAGEPOOL_QUEUED);
    CHECK(wait_for(&ran[C7], 1, 30000));
    CHECK(put("/disk/g", C7, 16) == STAGEPOOL_FULL); /* found full: the hold starts */
    open_gate(C7, 1);
    CHECK(wait_for(&finished[C7], 1, 30000));
    stagepool_drain_vol(C7);
    CHECK(put("/disk/g", C7, 16) == STAGEPOOL_QUEUED); /* room: gets in, and clears the hold */
    CHECK(wait_for(&finished[C7], 2, 30000));
    stagepool_drain_vol(C7);
    open_gate(C7, 0); /* the next job of the volume hangs again */
    stagepool_test_config(1, 60000, 1);
    CHECK(put("/disk/g", C7, 16) == STAGEPOOL_QUEUED);
    CHECK(wait_for(&ran[C7], 3, 30000));
    putter p = {"/disk/g", C7, 16, -1, {0}};
    pthread_t th;
    pthread_create(&th, NULL, put_main, &p);
    usleep(200000); /* it is waiting for room by now (it only has to be there: the wait is a minute) */
    CHECK(!atomic_load(&p.done));
    open_gate(C7, 1);
    CHECK(wait_for(&p.done, 1, 20000));
    CHECK(p.rc == STAGEPOOL_QUEUED); /* it waited: an old hold would have refused it at once */
    stagepool_stop();
    pthread_join(th, NULL);
    stagepool_test_limits(0, 10000);
    printf("  a file that gets in clears the hold of a full pool\n");
}

/* A running job that stagepool_inflight looks at stays until it has looked: it may not leave the pool (the worker then
 * runs its done and frees it) in the middle of the walk. The hook stands in that middle: it lets the job's run return,
 * then gives the worker a second to go on, which it must not do. The second only gives a wrong pool the time to show
 * itself; a right one passes however slow the machine is. Mutant activeunlocked. */
static atomic_int walks;

static void on_active(void)
{
    atomic_fetch_add(&walks, 1);
    open_gate(C8, 1);
    CHECK(wait_for(&ran_end[C8], 1, 30000));
    CHECK(!wait_for(&finished[C8], 1, 1000)); /* the job left the pool while inflight looks at it */
}

static void test_inflight_holds(void)
{
    stagepool_test_config(1, 100, 4);
    CHECK(put("/disk/h", C8, 16) == STAGEPOOL_QUEUED);
    CHECK(wait_for(&ran[C8], 1, 30000)); /* running, held on its gate */
    stagepool_test_on_active(on_active);
    (void)stagepool_inflight(C8, "another.part"); /* what repld.c do_sync asks while the workers go on */
    stagepool_test_on_active(NULL);
    CHECK(atomic_load(&walks) == 1);
    CHECK(wait_for(&finished[C8], 1, 30000));
    stagepool_stop();
    printf("  a running job stays while inflight looks at it\n");
}

int main(int argc, char **argv)
{
    if (argc >= 3 && strcmp(argv[1], "--mutant") == 0) {
        static const struct {
            const char *name;
            int m;
        } MUT[] = {{"onepool", STAGEPOOL_MUT_ONEPOOL},         {"nosignal", STAGEPOOL_MUT_NOSIGNAL},
                   {"drainactive", STAGEPOOL_MUT_DRAINACTIVE}, {"nobytes", STAGEPOOL_MUT_NOBYTES},
                   {"nogive", STAGEPOOL_MUT_NOGIVE},           {"noexpire", STAGEPOOL_MUT_NOEXPIRE},
                   {"noclear", STAGEPOOL_MUT_NOCLEAR},
                   {"activeunlocked", STAGEPOOL_MUT_ACTIVEUNLOCKED}};
        int found = 0;
        for (size_t i = 0; i < sizeof MUT / sizeof *MUT; i++)
            if (strcmp(argv[2], MUT[i].name) == 0) {
                stagepool_set_mutant(MUT[i].m);
                found = 1;
            }
        if (!found) {
            fprintf(stderr, "unknown mutant %s\n", argv[2]);
            return 2;
        }
    }
    printf("stage pool\n");
    test_disk_hang();
    test_room_comes();
    test_drain_running();
    test_bytes();
    test_full_hold();
    test_full_cleared();
    test_inflight_holds();
    printf(failures ? "FAILED: %d checks\n" : "all tests passed\n", failures);
    return failures != 0;
}
