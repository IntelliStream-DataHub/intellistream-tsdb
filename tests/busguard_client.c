/* SPDX-License-Identifier: AGPL-3.0-only */
/* The client side of tests/test_busguard_server.sh: one raw query through a running tsdbd, on a connection of its own.
 *
 *   busguard-client HOST PORT SERIES START_MS END_MS
 *
 * prints "<rc> <rows>" (rc 0 or a negative TSDB_ERR_* code) and exits 0 whenever the request got an answer, so the
 * script judges the answer; exit 2 when there was no answer at all (no connection, unknown series, a connection that
 * ended: a tsdbd that died of SIGBUS ends here). */
#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>

#include "tsdb_client.h"

static int count_fn(void *ctx, const int64_t *ts, const float *v, size_t n)
{
    (void)ts;
    (void)v;
    *(size_t *)ctx += n;
    return 0;
}

int main(int argc, char **argv)
{
    if (argc != 6) {
        fprintf(stderr, "usage: busguard-client HOST PORT SERIES START_MS END_MS\n");
        return 2;
    }
    tsdbc *c = NULL;
    int rc = tsdbc_connect(argv[1], atoi(argv[2]), &c);
    if (rc != 0) {
        fprintf(stderr, "connect: %s\n", tsdbc_strerror(rc));
        return 2;
    }
    tsdbc_set_timeout(c, 30000);
    tsdb_sid id = 0;
    rc = tsdbc_series(c, argv[3], 0, &id);
    if (rc != 0) {
        fprintf(stderr, "series %s: %s\n", argv[3], tsdbc_strerror(rc));
        tsdbc_close(c);
        return 2;
    }
    size_t n = 0;
    rc = tsdbc_query_raw(c, id, strtoll(argv[4], NULL, 10), strtoll(argv[5], NULL, 10), count_fn, &n);
    printf("%d %zu\n", rc, n);
    fflush(stdout);
    /* a request that got an error answer leaves the connection usable: ask once more on it */
    if (rc != 0) {
        char name[256];
        if (tsdbc_series_name(c, id, name, sizeof name) != 0) {
            fprintf(stderr, "the connection did not survive the error answer\n");
            tsdbc_close(c);
            return 2;
        }
    }
    tsdbc_close(c);
    return 0;
}
