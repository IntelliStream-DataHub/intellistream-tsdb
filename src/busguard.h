/* SPDX-License-Identifier: AGPL-3.0-only */
/* busguard.h: a read error under a part's mapping fails one call, not the process.
 *
 * Parts are read in place through p->map. A bad sector, or a file truncated or failing under the mapping (NFS),
 * makes the kernel raise SIGBUS at the instruction that reads the page; nothing handled it, so tsdbd died and every
 * volume with it. A guarded call turns that fault into TSDB_ERR_IO for that call and marks the part damaged
 * (part_mark_fault: out of merges and drops, logged once, kept in memory only like part_mark_payload's mark).
 *
 * The guard is a leaf call: bg_run(p, fn, arg) sets a thread-local frame {the part's map range, a sigjmp_buf} with
 * sigsetjmp(env, 0) (no signal-mask syscall), calls fn(arg) and pops the frame. The handler jumps back into bg_run
 * only when this thread has a frame, the code says the address was not backed (BUS_ADRERR; macOS: any code, see
 * compat.h) and the address lies inside the frame's mapping; anything else is chained to the handler that was there
 * before, or to the default (the process dies of SIGBUS as it always did). A jump unwinds fn's frames only, never
 * bg_run's caller, so the rule for a guarded fn is narrow and checkable: between its first and last read of the map it
 * takes no lock, starts no allocation it does not record in memory its caller owns, and leaves no structure that
 * outlives the call half-updated. Locks its caller holds stay held and are released by the caller as usual.
 *
 * Installation is explicit (tsdb_sigbus_guard_install, include/tsdb.h): a library must not take a host's SIGBUS
 * handling over by itself. tsdbd installs it at start. Without it a guard costs a setjmp and a fault kills as before.
 */
#ifndef TSDB_BUSGUARD_H
#define TSDB_BUSGUARD_H

#include <stdatomic.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

struct part;

/* Runs fn(arg) under a guard for the mapping of p. Returns fn's result, or TSDB_ERR_IO after a fault inside p's
 * mapping (the part is then marked, what names the read for the log line). p must be a mapped part. */
int bg_run(const struct part *p, const char *what, int (*fn)(void *), void *arg);

/* memcpy(dst, src, n) from p's mapping, guarded: 0 or TSDB_ERR_IO (dst then holds any bytes). */
int bg_copy(const struct part *p, const char *what, void *dst, const void *src, size_t n);

/* Parts first marked by a fault since the start (all threads; a repeat fault of a part already marked is not
 * counted), each counted after its faulted flag is set (scrubd reads the count, then looks for the part). */
uint64_t bg_faults(void);
/* Whether this thread is inside a guarded call (tests: a guard must not stay armed after it returns). */
bool bg_armed(void);
/* Whether the handler is installed. */
bool bg_installed(void);

/* Called (no argument, any thread, possibly under engine locks: a leaf, it must take no engine lock) after a part is
 * first marked by a fault, so a scrubber can verify it at once: tsdbd's scrubd (server/scrubd.c). NULL: none. */
void bg_set_fault_hook(void (*fn)(void));
/* Marks p damaged after a fault in its mapping: out of merges and retention drops, one log line; counted in the
 * engine's st_broken_parts by the next part_count_fault (part.c) that sees it. */
void part_mark_fault(const struct part *p, const char *what);

#ifdef TSDB_TEST_HOOKS
enum { BG_MUT_NONE, BG_MUT_NOGUARD, BG_MUT_LEAVEARMED, BG_MUT_NOMARK, BG_MUT_NOFP, BG_MUT_NOADRERR, BG_MUT_TOMBSINMAP,
       BG_MUT_NOWINDOW };
extern int bg_test_mutant;
/* what (bg_run's word) the last part_mark_fault that marked a part named: which site met a fault first */
extern _Atomic(const char *) bg_test_last_what;
#endif

#endif
