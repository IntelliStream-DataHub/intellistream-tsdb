/* SPDX-License-Identifier: AGPL-3.0-only */
/* busguard.c: SIGBUS under a part's mapping fails one call (design: busguard.h).
 *
 * The handler reads one thread-local pointer and calls only siglongjmp, sigaction and raise. The pointer has the
 * default TLS model, never initial-exec: that would mark libtsdb.so STATIC_TLS, and its TLS (some 15 KiB) does not fit
 * glibc's static surplus, so every dlopen of the library (Java FFM, Python ctypes, the Python extension that compiles
 * the engine in) would fail with "cannot allocate memory in static TLS block" (tests/test_dlopen.c). In tsdbd and any
 * executable the linker relaxes the access to a plain offset; in a dlopen'ed library it is a __tls_get_addr, which
 * allocates the thread's block only on its first access: a thread that armed a guard has made that access already, so
 * a fault under a guard never allocates in the handler. A thread that never armed one and faults allocates there once
 * (a SIGBUS that is not ours, about to be chained): that could deadlock only if the fault came inside malloc itself,
 * whose memory is anonymous and never raises SIGBUS. It is
 * installed with SA_NODEFER and an empty mask, so the jump (sigsetjmp(env, 0): no mask syscall per guard) leaves no
 * signal blocked behind it; a second fault in the same thread later is handled the same way, never a forced kill.
 *
 * The floating-point control state: the kernel starts a signal handler with a clean FPU state (MXCSR and the x87
 * control word at their defaults), and siglongjmp restores neither, so a jump would leave the caller's thread with
 * round-to-nearest and without its flush-to-zero bits, and skip the fp_restore of a codec entry (fpmode.h) that faulted
 * in the middle. bg_run saves the control state before it arms the frame and puts it back on the jump path only (two
 * register reads per guard, no syscall): MXCSR's control bits and the x87 control word on x86, FPCR on arm64 (its
 * flush-to-zero too, which fegetround cannot see), the rounding direction elsewhere.
 *
 * ThreadSanitizer does not survive a jump out of a signal handler it intercepted (its in-handler count stays raised,
 * and the next malloc aborts the process as a signal-unsafe call): under TSan the handler is not installed
 * (TSDB_ERR_INVALID), and a SIGBUS kills as before. */
#define _GNU_SOURCE
#include "busguard.h"
#include "compat.h"
#include "internal.h"

#include <pthread.h>
#if defined(__SSE2__)
#include <xmmintrin.h>
#else
#include <fenv.h>
#endif
#include <setjmp.h>
#include <signal.h>
#include <stdatomic.h>
#include <stdio.h>
#include <string.h>

#if defined(__SANITIZE_THREAD__)
#define BG_TSAN 1
#elif defined(__has_feature)
#if __has_feature(thread_sanitizer)
#define BG_TSAN 1
#endif
#endif

#if defined(__SSE2__)
#define BG_MXCSR_FLAGS 0x3fu /* the sticky exception flags: left as they are now */
typedef struct bg_fpstate {
    unsigned mxcsr;
#if defined(__x86_64__) || defined(__i386__)
    unsigned short x87cw;
#endif
} bg_fpstate;
static inline void bg_fp_save(bg_fpstate *f)
{
    f->mxcsr = _mm_getcsr();
#if defined(__x86_64__) || defined(__i386__)
    __asm__ volatile("fnstcw %0" : "=m"(f->x87cw));
#endif
}
static inline void bg_fp_back(const bg_fpstate *f)
{
    _mm_setcsr((f->mxcsr & ~BG_MXCSR_FLAGS) | (_mm_getcsr() & BG_MXCSR_FLAGS));
#if defined(__x86_64__) || defined(__i386__)
    __asm__ volatile("fldcw %0" : : "m"(f->x87cw));
#endif
}
#elif defined(__aarch64__)
/* FPCR whole: rounding, flush-to-zero, FEAT_AFP's FIZ and AH (the bits fpmode.h's fp_nearest clears) and the rest of
 * the control word. It holds no sticky flags (those are in FPSR, left as they are), so the saved value goes back as is. */
typedef struct bg_fpstate {
    uint64_t fpcr;
} bg_fpstate;
static inline void bg_fp_save(bg_fpstate *f) { __asm__ volatile("mrs %0, fpcr" : "=r"(f->fpcr)); }
static inline void bg_fp_back(const bg_fpstate *f) { __asm__ volatile("msr fpcr, %0" : : "r"(f->fpcr)); }
#else
typedef struct bg_fpstate {
    int round;
} bg_fpstate;
static inline void bg_fp_save(bg_fpstate *f) { f->round = fegetround(); }
static inline void bg_fp_back(const bg_fpstate *f) { fesetround(f->round); }
#endif

typedef struct bg_frame {
    struct bg_frame *prev;
    uintptr_t lo;  /* the mapping a jump may come from: [lo, lo + len) */
    size_t len;
    uintptr_t addr; /* set by the handler before it jumps */
    bg_fpstate fp;  /* the caller's floating-point control state, put back after a jump */
    sigjmp_buf env;
} bg_frame;

static __thread bg_frame *bg_cur;
static _Atomic uint64_t bg_nfaults;
static struct sigaction bg_old; /* written once, before the handler is live */
static atomic_bool bg_on;
static pthread_mutex_t bg_mu = PTHREAD_MUTEX_INITIALIZER;
static void (*_Atomic bg_hook)(void);
#ifdef TSDB_TEST_HOOKS
int bg_test_mutant;
_Atomic(const char *) bg_test_last_what;
#endif

/* Not ours: as if the handler had never been installed. The saved handler gets the signal; a default (or ignored:
 * the kernel does not ignore a fault) disposition is restored, and the fault, re-run on return, ends the process with
 * SIGBUS as before; a SIGBUS sent by kill() has no instruction to re-run and is raised again. */
static void bg_chain(int sig, siginfo_t *si, void *uc)
{
    if (bg_old.sa_flags & SA_SIGINFO) {
        if (bg_old.sa_sigaction) {
            bg_old.sa_sigaction(sig, si, uc);
            return;
        }
    } else if (bg_old.sa_handler != SIG_DFL && bg_old.sa_handler != SIG_IGN) {
        bg_old.sa_handler(sig);
        return;
    } else if (bg_old.sa_handler == SIG_IGN && si->si_code <= 0) {
        return; /* a sent SIGBUS the host ignored stays ignored */
    }
    struct sigaction d;
    memset(&d, 0, sizeof d);
    d.sa_handler = SIG_DFL;
    sigemptyset(&d.sa_mask);
    sigaction(SIGBUS, &d, NULL);
    if (si->si_code <= 0) /* SI_USER, SI_QUEUE, SI_TKILL: sent, not a fault */
        raise(SIGBUS);
}

static void bg_handler(int sig, siginfo_t *si, void *uc)
{
    bg_frame *f = bg_cur;
    bool adrerr = TSDB_BUS_IS_ADRERR(si->si_code);
#ifdef TSDB_TEST_HOOKS
    adrerr |= bg_test_mutant == BG_MUT_NOADRERR;
#endif
    if (f && adrerr && (uintptr_t)si->si_addr - f->lo < f->len) {
        f->addr = (uintptr_t)si->si_addr;
        siglongjmp(f->env, 1);
    }
    bg_chain(sig, si, uc);
}

int tsdb_sigbus_guard_install(void)
{
    pthread_mutex_lock(&bg_mu);
    int rc = 0;
#ifdef BG_TSAN
    (void)bg_handler;
    rc = TSDB_ERR_INVALID; /* the jump breaks ThreadSanitizer's signal bookkeeping (above): not installed */
#else
    struct sigaction now;
    if (atomic_load(&bg_on)) {
        /* installed before: still ours? A handler installed later (a JVM loaded after tsdb) has taken SIGBUS over and
         * chains to ours or not, its choice; reinstalling would make ours chain to it and it to ours. Said, not fixed. */
        if (sigaction(SIGBUS, NULL, &now) != 0)
            rc = TSDB_ERR_IO;
        else if (!(now.sa_flags & SA_SIGINFO) || now.sa_sigaction != bg_handler)
            rc = TSDB_ERR_INVALID;
    } else {
        struct sigaction sa;
        memset(&sa, 0, sizeof sa);
        sa.sa_sigaction = bg_handler;
        sa.sa_flags = SA_SIGINFO | SA_NODEFER | SA_ONSTACK;
        sigemptyset(&sa.sa_mask);
        /* the old one is saved before ours goes live, so a fault in between never reads a half-written copy */
        if (sigaction(SIGBUS, NULL, &bg_old) != 0 || sigaction(SIGBUS, &sa, NULL) != 0 ||
            sigaction(SIGBUS, NULL, &now) != 0)
            rc = TSDB_ERR_IO;
        else if (!(now.sa_flags & SA_SIGINFO) || now.sa_sigaction != bg_handler)
            rc = TSDB_ERR_INVALID; /* refused (ASan with handle_sigbus=1 keeps its own: handle_sigbus=0) */
        else
            atomic_store(&bg_on, true);
    }
#endif
    pthread_mutex_unlock(&bg_mu);
    return rc;
}

bool bg_installed(void)
{
    struct sigaction now;
    return atomic_load(&bg_on) && sigaction(SIGBUS, NULL, &now) == 0 && (now.sa_flags & SA_SIGINFO) &&
           now.sa_sigaction == bg_handler;
}
bool bg_armed(void) { return bg_cur != NULL; }
uint64_t bg_faults(void) { return atomic_load(&bg_nfaults); }

void part_mark_fault(const part *p, const char *what)
{
    part *w = (part *)p; /* the flags are atomic; the rest of the part is not touched */
    /* bg_nfaults moves only after faulted is set: scrubd (fault_priority) reads the count, then looks for a faulted
     * part; counted first, a scrub between the two stores took the count, found nothing and then slept through the
     * hook's wake until the volume's next pass */
    if (atomic_exchange(&w->damaged, true))
        return; /* marked before (and counted by whoever marked it, or by part_count_fault for an earlier fault); no
                 * new count either: scrubd would look through every held volume's parts again for nothing */
    /* whoever finds faulted set and fault_counted not yet counts it in the engine's st_broken_parts
     * (part_count_fault): this function has no engine to count in */
    atomic_store(&w->faulted, true);
    atomic_fetch_add(&bg_nfaults, 1);
#ifdef TSDB_TEST_HOOKS
    atomic_store(&bg_test_last_what, what);
#endif
    fprintf(stderr, "tsdb: %s: reading part %s failed under its mapping (SIGBUS: a read error of the disk, or the "
                    "file was truncated or failed under it): the call fails with TSDB_ERR_IO, the part is left out "
                    "of merges and retention drops, other parts and volumes go on; check the disk and restore the "
                    "part from a backup or snapshot (a restart reads it again)\n", what, p->name);
    void (*hook)(void) = atomic_load(&bg_hook);
    if (hook)
        hook();
}

void bg_set_fault_hook(void (*fn)(void)) { atomic_store(&bg_hook, fn); }

int bg_run(const part *p, const char *what, int (*fn)(void *), void *arg)
{
#ifdef TSDB_TEST_HOOKS
    if (bg_test_mutant == BG_MUT_NOGUARD)
        return fn(arg);
#endif
    bg_frame f;
    f.prev = bg_cur;
    f.lo = (uintptr_t)p->map;
    f.len = p->map_len;
    f.addr = 0;
    bg_fp_save(&f.fp);
    if (sigsetjmp(f.env, 0)) {
        bg_cur = f.prev; /* f.prev, f.fp, p and what were set before the sigsetjmp and never changed after it */
        atomic_signal_fence(memory_order_seq_cst);
#ifdef TSDB_TEST_HOOKS
        if (bg_test_mutant != BG_MUT_NOFP)
#endif
            bg_fp_back(&f.fp);
#ifdef TSDB_TEST_HOOKS
        if (bg_test_mutant == BG_MUT_NOMARK) {
            atomic_fetch_add(&bg_nfaults, 1);
            return TSDB_ERR_IO;
        }
#endif
        part_mark_fault(p, what); /* counts the fault in bg_nfaults */
        return TSDB_ERR_IO;
    }
    bg_cur = &f;
    atomic_signal_fence(memory_order_seq_cst); /* the frame is visible to the handler before fn reads the map */
    int rc = fn(arg);
    atomic_signal_fence(memory_order_seq_cst);
#ifdef TSDB_TEST_HOOKS
    if (bg_test_mutant == BG_MUT_LEAVEARMED)
        return rc;
#endif
    bg_cur = f.prev;
    return rc;
}

typedef struct bg_copy_arg {
    void *dst;
    const void *src;
    size_t n;
} bg_copy_arg;

static int bg_copy_g(void *arg)
{
    const bg_copy_arg *a = arg;
    memcpy(a->dst, a->src, a->n);
    return 0;
}

int bg_copy(const part *p, const char *what, void *dst, const void *src, size_t n)
{
    bg_copy_arg a = {dst, src, n};
    return bg_run(p, what, bg_copy_g, &a);
}
