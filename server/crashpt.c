/* SPDX-License-Identifier: AGPL-3.0-only */
/* Crash points: see crashpt.h. */
#include "crashpt.h"

#ifdef TSDB_TEST_HOOKS
#include <errno.h>
#include <limits.h>
#include <pthread.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>
#ifdef __linux__
#include <sys/syscall.h>
#endif

const char *const crash_point_names[CRASH_POINT_COUNT] = {
#define X(id, name) name,
    CRASH_POINTS(X)
#undef X
};

_Atomic int crashpt_state = -1;
static int armed_id = -1; /* written once, before crashpt_state leaves -1 (release), read after an acquire load */
static long armed_n = 1;
static pthread_once_t arm_once = PTHREAD_ONCE_INIT;
static _Atomic long hits;
static char armed_after[PATH_MAX]; /* "@path": passes count only once this file exists; written once, like armed_id */
static _Atomic int after_seen;
static bool armed_once; /* "@!path": the crash takes that file away; written once, like armed_id */

static void say(const char *msg, const char *name, long n)
{
    char line[200];
    int len = snprintf(line, sizeof line, "tsdbd: crash point %s (%s %ld)\n", name, msg, n);
    if (len > 0) {
        size_t w = (size_t)len < sizeof line ? (size_t)len : sizeof line - 1;
        (void)!write(2, line, w);
    }
}

/* Reads TSDB_CRASH_AT once (pthread_once: the points sit in several threads, and `armed_id` is written here only). */
static void arm_from_env(void)
{
    const char *e = getenv("TSDB_CRASH_AT");
    if (!e || !*e) {
        atomic_store_explicit(&crashpt_state, 0, memory_order_release);
        return;
    }
    char spec[PATH_MAX + 96];
    snprintf(spec, sizeof spec, "%s", e);
    char *at = strchr(spec, '@');
    if (at) {
        *at = 0;
        if (at[1] == '!') {
            armed_once = true;
            at++;
        }
        if (!at[1]) {
            say("empty trigger path in TSDB_CRASH_AT, exiting with status 2: ", spec, 0);
            _exit(2);
        }
        snprintf(armed_after, sizeof armed_after, "%s", at + 1);
    }
    long n = 1;
    char *colon = strchr(spec, ':');
    if (colon) {
        *colon = 0;
        char *end;
        n = strtol(colon + 1, &end, 10);
        if (*end || n < 1) {
            say("bad count in TSDB_CRASH_AT, exiting with status 2: ", spec, n);
            _exit(2);
        }
    }
    int id = -1;
    for (int i = 0; i < CRASH_POINT_COUNT; i++)
        if (!strcmp(spec, crash_point_names[i]))
            id = i;
    if (id < 0) {
        say("unknown, exiting with status 2: ", spec, 0);
        _exit(2);
    }
    armed_id = id;
    armed_n = n;
    atomic_store_explicit(&crashpt_state, 1, memory_order_release);
}

/* The end of a crash point: the process stops as a power cut would stop it, running nothing of its own on the way out.
 * Not _exit(): a sanitizer intercepts that and runs its finalizer first, and ThreadSanitizer's reports every thread that
 * finished and was not joined yet (a leak only at a clean exit, which joins them); with halt_on_error=1 (make tsan) the
 * report itself ends the process with status 66, so a harness that waits for 99 saw a failure that was no bug of the code
 * at the point (test_cluster initcrash, snapkill under TSan). exit_group is the system call _exit makes; a report a
 * sanitizer had to make before this point was made when it was found (halt_on_error) or stays in the log. */
static void power_cut_exit(void)
{
#ifdef __linux__
    syscall(SYS_exit_group, CRASH_EXIT_STATUS);
#endif
    _exit(CRASH_EXIT_STATUS);
}

void crashpt_slow(enum crash_point_id id)
{
    pthread_once(&arm_once, arm_from_env);
    if (atomic_load_explicit(&crashpt_state, memory_order_acquire) != 1 || id != armed_id)
        return;
    if (armed_after[0] && !atomic_load_explicit(&after_seen, memory_order_relaxed)) {
        struct stat st;
        if (stat(armed_after, &st) != 0)
            return; /* not triggered yet: this pass does not count */
        atomic_store_explicit(&after_seen, 1, memory_order_relaxed);
    }
    long h = atomic_fetch_add(&hits, 1) + 1;
    if (h != armed_n)
        return;
    /* one crash per file: unlink gives it to one process, and a process that finds it gone runs on (its pass is spent) */
    if (armed_once && unlink(armed_after) != 0 && errno == ENOENT)
        return;
    char line[200];
    int len = snprintf(line, sizeof line, "tsdbd: crash point %s (hit %ld): exiting with status %d\n",
                       crash_point_names[id], h, CRASH_EXIT_STATUS);
    if (len > 0) {
        size_t w = (size_t)len < sizeof line ? (size_t)len : sizeof line - 1;
        (void)!write(2, line, w);
    }
    power_cut_exit();
}
#else
typedef int crashpt_disabled_t;
#endif
