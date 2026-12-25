/* SPDX-License-Identifier: AGPL-3.0-only */
/* The follower's stage workers, one bounded pool per disk: see stagepool.h. */
#define _GNU_SOURCE
#include "stagepool.h"
#include "compat.h"

#include <pthread.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

enum { WORKERS_DEFAULT = 32, MAX_JOBS_DEFAULT = 1024, WAIT_MS_DEFAULT = 2000, FULL_HOLD_MS = 10000 };
#define MAX_BYTES_DEFAULT ((size_t)512u << 20)

struct job {
    struct job *next;
    const struct stagepool_ops *ops;
    void *ctx;
    uint32_t volume;
    char name[256];
    uint8_t *buf;
    size_t total;
};

struct pool {
    struct pool *next;
    char *disk;
    pthread_cond_t cv;       /* a job queued, or stopping */
    pthread_cond_t space_cv; /* a job finished: room for one more */
    pthread_t *th;
    int nworkers;
    size_t njobs, bytes;
    struct job *qhead, *qtail, *active;
    int64_t full_until_ms; /* found full and waited for in vain until then: refuse at once (0: not) */
};

static struct {
    pthread_mutex_t mu;
    pthread_cond_t drain_cv;
    struct pool *pools;
    int stopping, drain_waiters;
    int waiters; /* enqueues waiting for room in some pool: stop frees no pool under them */
    int workers, wait_ms;
    size_t max_jobs, max_bytes;
    int hold_ms; /* tests: how long a pool found full refuses at once (0: FULL_HOLD_MS) */
    int mutant;
    void (*on_active)(void); /* tests: stagepool_inflight is about to read a running job */
} SP = {.mu = PTHREAD_MUTEX_INITIALIZER, .drain_cv = PTHREAD_COND_INITIALIZER};

void stagepool_test_config(int workers, int wait_ms, size_t max_jobs)
{
    pthread_mutex_lock(&SP.mu);
    if (workers > 0)
        SP.workers = workers;
    if (wait_ms >= 0)
        SP.wait_ms = wait_ms;
    if (max_jobs)
        SP.max_jobs = max_jobs;
    pthread_mutex_unlock(&SP.mu);
}

void stagepool_test_limits(size_t max_bytes, int hold_ms)
{
    pthread_mutex_lock(&SP.mu);
    if (max_bytes)
        SP.max_bytes = max_bytes;
    if (hold_ms > 0)
        SP.hold_ms = hold_ms;
    pthread_mutex_unlock(&SP.mu);
}

void stagepool_set_mutant(int m)
{
    pthread_mutex_lock(&SP.mu);
    SP.mutant = m;
    pthread_mutex_unlock(&SP.mu);
}

void stagepool_test_on_active(void (*fn)(void))
{
    pthread_mutex_lock(&SP.mu);
    SP.on_active = fn;
    pthread_mutex_unlock(&SP.mu);
}

static int64_t mono_ms(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (int64_t)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

static void *worker_main(void *arg)
{
    struct pool *p = arg;
    for (;;) {
        pthread_mutex_lock(&SP.mu);
        while (!p->qhead && !SP.stopping)
            pthread_cond_wait(&p->cv, &SP.mu);
        if (!p->qhead && SP.stopping) {
            pthread_mutex_unlock(&SP.mu);
            return NULL;
        }
        struct job *j = p->qhead;
        p->qhead = j->next;
        if (!p->qhead)
            p->qtail = NULL;
        j->next = p->active;
        p->active = j;
        pthread_mutex_unlock(&SP.mu);

        j->ops->run(j->ctx, j->volume, j->name, j->buf, j->total);
        free(j->buf);
        j->buf = NULL;

        pthread_mutex_lock(&SP.mu);
        for (struct job **pp = &p->active; *pp; pp = &(*pp)->next) {
            if (*pp == j) {
                *pp = j->next;
                break;
            }
        }
        p->njobs--;
        if (SP.mutant != STAGEPOOL_MUT_NOGIVE)
            p->bytes -= j->total;
        /* every waiter looks again: they ask for different sizes (the bound is on bytes), so the one a signal wakes may
         * still not fit while another would */
        if (SP.mutant != STAGEPOOL_MUT_NOSIGNAL)
            pthread_cond_broadcast(&p->space_cv);
        if (SP.drain_waiters > 0)
            pthread_cond_broadcast(&SP.drain_cv);
        pthread_mutex_unlock(&SP.mu);

        j->ops->done(j->ctx); /* after the job is gone from the lists: the woken volume must not find it in flight */
        free(j);
    }
}

/* the pool of a disk, made (with its workers) at first use; SP.mu held; NULL when no worker could start */
static struct pool *pool_of(const char *disk)
{
    if (SP.mutant == STAGEPOOL_MUT_ONEPOOL)
        disk = "";
    for (struct pool *p = SP.pools; p; p = p->next)
        if (strcmp(p->disk, disk) == 0)
            return p;
    int want = SP.workers > 0 ? SP.workers : WORKERS_DEFAULT;
    struct pool *p = calloc(1, sizeof *p);
    if (!p)
        return NULL;
    p->disk = strdup(disk);
    p->th = calloc((size_t)want, sizeof *p->th);
    if (!p->disk || !p->th) {
        free(p->disk);
        free(p->th);
        free(p);
        return NULL;
    }
    pthread_cond_init(&p->cv, NULL);
    tsdb_cond_init_mono(&p->space_cv);
    for (int i = 0; i < want; i++)
        if (pthread_create(&p->th[p->nworkers], NULL, worker_main, p) == 0)
            p->nworkers++;
    if (p->nworkers == 0) {
        free(p->disk);
        free(p->th);
        free(p);
        return NULL;
    }
    p->next = SP.pools;
    SP.pools = p;
    return p;
}

int stagepool_enqueue(const struct stagepool_ops *ops, const char *disk, void *ctx, uint32_t volume, const char *name,
                      uint8_t *buf, size_t total)
{
    struct job *j = malloc(sizeof *j);
    if (!j)
        return STAGEPOOL_NOPOOL;
    j->next = NULL;
    j->ops = ops;
    j->ctx = ctx;
    j->volume = volume;
    snprintf(j->name, sizeof j->name, "%s", name);
    j->buf = buf;
    j->total = total;

    pthread_mutex_lock(&SP.mu);
    struct pool *p = SP.stopping ? NULL : pool_of(disk);
    if (!p) {
        pthread_mutex_unlock(&SP.mu);
        free(j);
        return STAGEPOOL_NOPOOL;
    }
    size_t max_jobs = SP.max_jobs ? SP.max_jobs : MAX_JOBS_DEFAULT;
    size_t max_bytes = SP.mutant == STAGEPOOL_MUT_NOBYTES ? SIZE_MAX : SP.max_bytes ? SP.max_bytes : MAX_BYTES_DEFAULT;
    int wait_ms = SP.wait_ms ? SP.wait_ms : WAIT_MS_DEFAULT;
    int hold_ms = SP.hold_ms ? SP.hold_ms : FULL_HOLD_MS;
    struct timespec until;
    bool timed = false;
    while (!SP.stopping && (p->njobs >= max_jobs || p->bytes + total > max_bytes)) {
        if (p->njobs == 0) { /* a file that cannot fit even an empty pool: not this pool's refusal */
            pthread_mutex_unlock(&SP.mu);
            free(j);
            return STAGEPOOL_NOPOOL;
        }
        int64_t now = mono_ms();
        if (p->full_until_ms && (now < p->full_until_ms || SP.mutant == STAGEPOOL_MUT_NOEXPIRE)) {
            pthread_mutex_unlock(&SP.mu);
            free(j);
            return STAGEPOOL_FULL;
        }
        if (!timed) {
            tsdb_cond_deadline_ms(&until, wait_ms);
            timed = true;
        }
        SP.waiters++;
        int wrc = pthread_cond_timedwait(&p->space_cv, &SP.mu, &until);
        SP.waiters--;
        if (SP.stopping)
            pthread_cond_broadcast(&SP.drain_cv);
        /* a wait that timed out looks once more: room that came in its last instant is room */
        if (wrc != 0 && !SP.stopping && (p->njobs >= max_jobs || p->bytes + total > max_bytes)) {
            p->full_until_ms = mono_ms() + hold_ms;
            pthread_mutex_unlock(&SP.mu);
            free(j);
            return STAGEPOOL_FULL;
        }
    }
    if (SP.stopping) {
        pthread_mutex_unlock(&SP.mu);
        free(j);
        return STAGEPOOL_NOPOOL;
    }
    if (SP.mutant != STAGEPOOL_MUT_NOCLEAR)
        p->full_until_ms = 0;
    if (p->qtail)
        p->qtail->next = j;
    else
        p->qhead = j;
    p->qtail = j;
    p->njobs++;
    p->bytes += total;
    pthread_cond_signal(&p->cv);
    pthread_mutex_unlock(&SP.mu);
    return STAGEPOOL_QUEUED;
}

int stagepool_inflight(uint32_t volume, const char *name)
{
    int found = 0;
    /* one hold of SP.mu over both lists of every pool: a worker takes its job out of `active` under it and frees the job
     * right after, so a walk of `active` without it would read jobs that are gone */
    pthread_mutex_lock(&SP.mu);
    bool unlocked = SP.mutant == STAGEPOOL_MUT_ACTIVEUNLOCKED;
    for (struct pool *p = SP.pools; p && !found; p = p->next) {
        for (struct job *j = p->qhead; j && !found; j = j->next)
            if (j->volume == volume && strcmp(j->name, name) == 0)
                found = 1;
        if (unlocked)
            pthread_mutex_unlock(&SP.mu);
        for (struct job *j = p->active; j && !found; j = j->next) {
            if (SP.on_active)
                SP.on_active();
            if (j->volume == volume && strcmp(j->name, name) == 0)
                found = 1;
        }
        if (unlocked)
            pthread_mutex_lock(&SP.mu);
    }
    pthread_mutex_unlock(&SP.mu);
    return found;
}

void stagepool_drain_vol(uint32_t volume)
{
    pthread_mutex_lock(&SP.mu);
    SP.drain_waiters++;
    for (;;) {
        int busy = 0;
        for (struct pool *p = SP.pools; p && !busy; p = p->next) {
            for (struct job *j = p->qhead; j && !busy; j = j->next)
                if (j->volume == volume)
                    busy = 1;
            for (struct job *j = p->active; j && !busy && SP.mutant != STAGEPOOL_MUT_DRAINACTIVE; j = j->next)
                if (j->volume == volume)
                    busy = 1;
        }
        if (!busy)
            break;
        pthread_cond_wait(&SP.drain_cv, &SP.mu);
    }
    SP.drain_waiters--;
    pthread_mutex_unlock(&SP.mu);
}

void stagepool_stop(void)
{
    pthread_mutex_lock(&SP.mu);
    SP.stopping = 1;
    struct pool *pools = SP.pools; /* new ones are made only while !stopping; the queued jobs run out, still visible */
    for (struct pool *p = pools; p; p = p->next) {
        pthread_cond_broadcast(&p->cv);
        pthread_cond_broadcast(&p->space_cv);
    }
    pthread_mutex_unlock(&SP.mu);
    for (struct pool *p = pools; p; p = p->next)
        for (int i = 0; i < p->nworkers; i++)
            pthread_join(p->th[i], NULL);
    pthread_mutex_lock(&SP.mu);
    while (SP.waiters > 0)
        pthread_cond_wait(&SP.drain_cv, &SP.mu);
    SP.pools = NULL;
    pthread_mutex_unlock(&SP.mu);
    while (pools) {
        struct pool *p = pools;
        pools = p->next;
        pthread_cond_destroy(&p->cv);
        pthread_cond_destroy(&p->space_cv);
        free(p->disk);
        free(p->th);
        free(p);
    }
    pthread_mutex_lock(&SP.mu);
    SP.stopping = 0;
    pthread_mutex_unlock(&SP.mu);
}
