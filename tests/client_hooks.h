/* SPDX-License-Identifier: AGPL-3.0-only */
/* The C client's test hooks: only in build/tsdb_client_hooks.o (client/tsdb_client.c compiled with
 * -DTSDBC_TEST_HOOKS), never in libtsdbclient.a or tsdb_client.h. */
#ifndef TSDB_CLIENT_HOOKS_H
#define TSDB_CLIENT_HOOKS_H

#include <stdint.h>

extern const char *tsdbc_test_nonce;    /* the client nonce of every later login when set */
extern int64_t tsdbc_test_rdma_retry_ms; /* the pause of AUTO's RDMA after a queue pair failed (0: five minutes) */
extern unsigned tsdbc_test_pbkdf2_runs; /* PBKDF2 runs of the key cache so far */
/* client/tsdb_spool.c built with -DTSDBC_TEST_HOOKS (build/tsdb_spool_hooks.o): the durability bug to plant, by name
 * (fsyncignore curdirnosync segdirnosync rotatenosync currenamefirst mkdirnosync closehidesfail
 * wfailok weioplain drainon nowake closenosync mkdirmid flushnocursor flushcloserace parentdenied mkdirkeep), NULL for none */
extern const char *tsdbc_test_spool_mutant;
typedef struct tsdbc_spool tsdbc_spool;
/* called by tsdbc_spool_flush once it took its target, the spool's mutex released */
extern void (*tsdbc_test_spool_flush_hook)(tsdbc_spool *s);
extern void (*tsdbc_test_spool_close_hook)(tsdbc_spool *s);
/* fails the spool as a failed fsync does; returns TSDB_ERR_IO */
int tsdbc_test_spool_fail(tsdbc_spool *s);

#endif
