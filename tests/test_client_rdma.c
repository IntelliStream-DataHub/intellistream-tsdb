/* SPDX-License-Identifier: AGPL-3.0-only */
/* The C client over a real RDMA connection to tsdbd (docs/design-rdma.md §8): a collector that pipelines inserts
 * (tsdbc_insert_async) and reads nothing until tsdbc_wait. The server can send only as many replies as the client has
 * data slots, and gives a slot back when the client reads its bytes; the client must therefore take the replies off
 * its slots while it sends, or the server's output stops, and past --send-timeout tsdbd closes the connection with
 * the pending inserts indeterminate (it works over TCP, where the kernel buffers hold the replies). A burst followed by
 * a pause is the second half: nothing reads the slots then, and tsdbd leaves a small unread backlog alone.
 * Needs an active IB HCA or Soft-RoCE device (tests/rdma_dev.h): skips cleanly without one unless
 * TSDB_RDMA_REQUIRED=1. Usage: test_client_rdma [SCRATCH]; TSDBD names the server binary (default build/tsdbd). */
#define _GNU_SOURCE
#include "harness.h"
#include "rdma_dev.h"
#include "tsdb_client.h"

#include <stdint.h>
#include <sys/stat.h>
#include <time.h>

static int failures;
#define CHECK(c)                                                                                                       \
    do {                                                                                                               \
        if (!(c)) {                                                                                                    \
            fprintf(stderr, "%s:%d: check failed: %s\n", __FILE__, __LINE__, #c);                                      \
            failures++;                                                                                                \
        }                                                                                                              \
    } while (0)

static void sleep_ms(int ms)
{
    struct timespec t = {ms / 1000, (long)(ms % 1000) * 1000000L};
    nanosleep(&t, NULL);
}

int main(int argc, char **argv)
{
    const char *scratch = argc > 1 ? argv[1] : "/tmp";
    th_watchdog("test_client_rdma", 300);
    struct rdma_dev_info di;
    char reason[256];
    if (!rdma_dev_discover(&di, reason, sizeof reason)) {
        if (rdma_dev_required()) {
            fprintf(stderr, "test_client_rdma: FAIL: TSDB_RDMA_REQUIRED=1 (%s)\n", reason);
            return 1;
        }
        printf("test_client_rdma: skipped (%s)\n", reason);
        return 0;
    }
    const char *bin = getenv("TSDBD") ? getenv("TSDBD") : "build/tsdbd";
    char dir[512], pf[600], follow[64];
    snprintf(dir, sizeof dir, "%s/test_client_rdma.%d", scratch, (int)getpid());
    if (mkdir(dir, 0755) != 0) {
        perror("mkdir");
        return 2;
    }
    th_portfile(pf, sizeof pf, dir);
    th_follow_me(follow, sizeof follow);
    pid_t pid = fork();
    if (pid == 0) {
        const char *av[24];
        int n = 0;
        av[n++] = "tsdbd";
        av[n++] = "--no-config";
        av[n++] = "--dir", av[n++] = dir;
        av[n++] = "--port", av[n++] = "0";
        av[n++] = "--port-file", av[n++] = pf;
        av[n++] = "--no-fsync";
        av[n++] = "--no-auth";
        av[n++] = "--client-rdma", av[n++] = "on";
        av[n++] = "--client-rdma-pool-mb", av[n++] = "4";
        if (di.spec[0]) {
            av[n++] = "--client-rdma-device";
            av[n++] = di.spec;
        }
        av[n++] = "--send-timeout", av[n++] = "2";
        av[n++] = follow;
        av[n] = NULL;
        execv(bin, (char *const *)av);
        _exit(127);
    }
    int port = th_await(pf, pid, 30000);
    if (port <= 0) {
        fputs(th_why, stderr);
        return 2;
    }
    tsdbc_options o = {.rdma = TSDBC_RDMA_ON, .rdma_dev = di.spec[0] ? di.spec : NULL, .connect_ms = 10000};
    tsdbc *c = NULL;
    int rc = tsdbc_connect_opts("127.0.0.1", port, &o, &c);
    CHECK(rc == 0);
    CHECK(c && tsdbc_is_rdma(c));
    if (c && tsdbc_is_rdma(c)) {
        tsdb_sid id = 0;
        CHECK(tsdbc_series(c, "pump.flow", 1, &id) == 0);
        /* one row every 100 ms for 8 s: 80 replies, ten times the slots, four times --send-timeout */
        int bad = 0;
        for (int i = 0; i < 80 && !bad; i++) {
            int64_t ts = 1700000000000LL + i;
            float v = (float)i;
            bad = tsdbc_insert_series_async(c, id, &ts, &v, 1);
            if (bad)
                fprintf(stderr, "insert %d: error %d (%s)\n", i, bad, tsdbc_strerror(bad));
            sleep_ms(100);
        }
        CHECK(bad == 0);
        rc = tsdbc_wait(c);
        if (rc)
            fprintf(stderr, "tsdbc_wait: error %d (%s)\n", rc, tsdbc_strerror(rc));
        CHECK(rc == 0);
        /* a burst of 40 replies (five times the slots), then the application works on for 5 s (2.5 times
         * --send-timeout) before it calls tsdbc_wait: nothing takes the replies off the slots meanwhile, and tsdbd must
         * not close the connection for what a TCP socket buffer would have held (it does not count a backlog of up to
         * 256 KiB against the send timeout) */
        for (int i = 0; i < 40 && rc == 0; i++) {
            int64_t ts = 1800000000000LL + i;
            float v = (float)i;
            rc = tsdbc_insert_series_async(c, id, &ts, &v, 1);
            if (rc)
                fprintf(stderr, "burst insert %d: error %d (%s)\n", i, rc, tsdbc_strerror(rc));
        }
        CHECK(rc == 0);
        sleep_ms(5000);
        rc = tsdbc_wait(c);
        if (rc)
            fprintf(stderr, "tsdbc_wait after the burst and the pause: error %d (%s)\n", rc, tsdbc_strerror(rc));
        CHECK(rc == 0);
    }
    if (c)
        tsdbc_close(c);
    int hung = 0;
    th_stop(pid, 15000, &hung);
    CHECK(!hung);
    unlink(pf);
    if (failures) {
        fprintf(stderr, "test_client_rdma: %d check(s) failed (database kept in %s)\n", failures, dir);
        return 1;
    }
    char cmd[600];
    snprintf(cmd, sizeof cmd, "rm -rf '%s'", dir);
    if (system(cmd) != 0)
        fprintf(stderr, "test_client_rdma: could not remove %s\n", dir);
    printf("test_client_rdma: ok\n");
    return 0;
}
