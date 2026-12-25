/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * jepsen-cluster: a Jepsen-style run of a tsdbd cluster (docs/design-cluster.md 13.2, design-cluster-data.md 10.3).
 *
 *   jepsen_cluster --dir DIR [--nodes 5] [--seconds 30] [--nemesis kill,partition,pause,midcommit,power,fwdstall,
 *                  kill2,slow,longdown,rebuild,churn] [--workload meta,kv-local|kv|kv-via|classes] [--seed N]
 *                  [--crashfs build/libcrashfs.so] [--outagefs build/liboutagefs.so] [--retain-s S] [--mutant NAME]
 *
 * What it is. A runner starts 3-8 tsdbd (default 5), each a direct child with --port 0 --port-file,
 * --exit-with-parent=<this pid>, --cluster, a --state-dir and a --peer-advertise that names a proxy of this harness,
 * under a random cluster secret. It keeps a node table {pid, client port, peer port, proxy port} that is refreshed
 * only from a node's port file after a restart and checked with th_owns_port (AGENTS.md, Ports): a client connects
 * only to a port of that table and asks after the connect whether the node's pid LISTENS on it; tsdbc_set_retry(c, 0),
 * so the history records what the node answered, and a MOVED would be used for its node id only.
 *
 * The proxy. One listener per node (port 0, bound before the node starts; the node advertises it), one thread per
 * accepted link, so the whole peer traffic of the metadata group (Raft, heartbeats, the watch stream, JOIN and the
 * PROBE of a node add) goes through it: every link a later step adds on the peer port is seen too. The source member
 * id is in the plaintext HELLO. From AUTH on every frame carries an HMAC tag over a per-direction sequence number, so
 * single frames cannot be dropped or reordered without the receiver ending the link: a "drop" is a blackhole of
 * the whole pair. cut[from][to] holds the bytes of that direction (not read, and not forwarded) and holds the HELLO
 * of a new link unanswered; when the cut is lifted every held link is reset (both sockets), as a healed network
 * that lost its packets would be. delay[from][to] holds whole byte runs back in order. The admin ops of the CLI
 * (id 0 in the HELLO) are never touched: they go to the real peer port as `tsdb cluster` does. The proxy counts the
 * bytes forwarded per direction: a pair that was cut must not have exchanged any (the check that fails a partition
 * which was not applied, --mutant noop-partition).
 *
 * Nemeses (rounds, each healed and followed by a settle: every node up, one leader, every member UP, the same
 * metadata): kill (SIGKILL, restart; the Raft leader half of the time), partition (random halves, the leader cut from
 * everybody, a replica cut from the Raft leader only, a bridge, one direction, delays), pause (SIGSTOP for longer
 * than node_timeout, or than the lease), midcommit (a crash point of server/crashpt.h armed with TSDB_CRASH_AT: the
 * node ends with status 99 at it, is restarted and the hit counted; an armed point that never fired fails the run),
 * power (crashfs under the node's directory, SIGUSR2, exit status 99; at half of the starts, drawn from the seed,
 * CRASHFS_TEAR: unsynced appends cut at a sector or ended in garbage, sectors rewritten in place old or new each,
 * which reaches the torn and unsure paths of the two-slot files (REPL, FNO, the Raft hard state); at the other half
 * CRASHFS_KEEP_OLD: the least a disk must keep, rewrites in place come back old).
 *
 * R4's nemeses (the R4 plan; each is refused with a line while the track it needs is not on main: `r4nem[].built`):
 * kill2 (two servers SIGKILLed at once and restarted after 5 to 60 s: a volume may be unavailable meanwhile, and once
 * both are back every acknowledged write must be there: a kill is not a lost disk), slow (one server's whole data root
 * slowed for 5 to 30 s through the outagefs shim's `slow MS`, stacked with crashfs when power runs too: --outagefs),
 * longdown (a replica of kvr down past repl_retain_s, 3 s unless --retain-s says otherwise, under writes, then back:
 * it must take a snapshot, which shows as another inode of its v<N> (vdir_ino); the run fails when no round took one),
 * rebuild (a stopped
 * replica's v<N> removed, the server started, which refuses the volume, `tsdb cluster replica reset`, rebuilt by a
 * snapshot: R4's rebuild, a lost directory; design-cluster.md 13.2's "declare a server out, add a new one" is R9's) and
 * churn (`volume transfer` and `volume move --log` at random under the workloads, a move now and then cancelled; moves go
 * between the nodes, so kvr keeps 3 replicas; when churn is the only nemesis, every node's voltrace is followed and the
 * moved-from member must not leave the ISR before the new one joined, nor with fewer ISR members: r4_move_trace_check).
 * At the end of every run with kvr: the members of the final record are the
 * replicas compared (replicas_equal, rep_check), none is a learner, and no `v<N>.snap`, `v<N>.old`, `v<N>.removed-*` or
 * `snap_*` is left on any node. R4's crash points (server/crashpt.h: snap-received, snap-swapped, set-removed,
 * transfer-ready, move-added, move-shrunk, those that exist) are terminal points of kv and classes runs whose
 * nemeses provide their context (nem_terminal_r4). A refused nemesis exits 2; JEPSEN_R4_TRY=1 runs it anyway.
 *
 * Workloads. meta: sampled STATUS of every node; a term has at most one leader (election safety), every node gets
 * back, every member UP after each heal, the metadata equal on every node. kv-local: per node, one writer and one
 * reader on that node's own series, in a cluster volume of one replica on that node (kv_setup, kv_resolve), a history of writes (acknowledged / definitely failed /
 * indeterminate) and reads, and a checker, as in jepsen.c, with writes that are totally ordered by their one writer:
 *  1 durability: the final value of a key is not from a write that completed before an applied write of the key began;
 *  2 validity: a value seen was written at that key by a write that had begun and did not definitely fail;
 *  3 atomic visibility: a read that sees w at one of its keys sees w or newer at the others;
 *  4 no stale reads: a read that began after w was acknowledged sees w or newer at w's keys;
 *  5 monotonic reads: a session's later read is not older than an earlier one at any key.
 * kv and classes (not with kv-local in one run: kv-local's nodes run with TSDB_CLUSTER_WRITES=1, these with the
 * replication driver): one cluster volume "kvr" of 3 replicas, two series with a writer and a reader each through its
 * leader (checks 1-5 as above) and a filler series of inserts of 50-1550 rows at a frontier whose spacing cycles
 * every 16 acknowledged batches (most of them large writes, shipped as files); classes adds small partitions and granules,
 * quick flushes and idle merges so that series switch partition classes (CLASS markers in the stream). A replica silent
 * for isr_lag_ms (1 s) leaves kvr's ISR and the writes go on without it (one it held up until then may time out:
 * indeterminate, never a failure); it joins again once caught up. kvr's leader is a target of kill, power, pause and
 * a midcommit restart like any node (half of the picks go to it: pick_node), so the group fails the volume over under
 * load; the clients follow its leader as the record names it (kv_leader, from the sampler) and reconnect on MOVED or
 * UNAVAILABLE, and the readers go on through every failover: a node that does not lead kvr answers MOVED (tsdbd D5), so
 * a stale read can only come from a deposed leader that still answers, which its lease must prevent (check 4).
 * midcommit also arms one of the crash points of the driver (wal-before-send, acked-before-ok, prepared-before-commit,
 * class-switch: the leader ends there) or of a failover (fence-saved-before-reply: a replica, promote-before-epoch: the
 * new leader, depose-before-reopen: the old one) on every node at every start behind a trigger file, made past the
 * middle of the run (nem_terminal; a failover point after a cut of the leader from every other node, which makes the
 * failover). The trigger goes as soon as a node ended there, before anything is restarted, so the node that leads next
 * does not end at the same point (and restarts from then on arm nothing). The end check reads every replica directory in place, read-only, after the clean
 * stop (tests/cvol_check.c): the run first waits (90 s) for kvr's ISR to be whole again, then the replicas hold the
 * same rows (replicas_equal) and the keys of the leader's final read, and every replica holds each of the filler's
 * large writes whole or not at all, whole when acknowledged (fill_check).
 *
 * kv-via (--workload kv-via; S2-2, forwarding): kv's volume, writers and readers, but each client sends its operations
 * through a random member (a third of the picks of pick_node go to a node a client is on), so most of them reach kvr's
 * leader as a FORWARD of the entry node (server/fwdreq.h); `via_entry` is the choice. Checks 1-5 as in kv, plus
 *  6 read-your-writes: the read the writer thread makes on the connection of its own acknowledged write sees that
 *    write or newer (a read answered by a lagging replica fails it: the run under
 *    TSDB_REPLICA_READS=1, a test hook that lets replicas with a lease answer reads, must fail, selftest);
 *  7 old frame: nemesis fwdstall steers the writers to a random member that does not lead kvr and makes it hold its
 *    next forwards (the hook file `fwd-stall` in its directory, TSDBD_TEST_FWD_STALL) for 1.8 s, beyond the 1 s forward
 *    age, so a frame the entry sent late would be a write the client has long given up on: no write that begins in the
 *    window and lasts 1.3 s or more may be acknowledged by it (TSDBD_FWD_MUTANT=fwdoldframe must fail, selftest). The
 *    run also fails when no write, read and read-your-writes read went through a member that does not lead kvr, and
 *    when fwdstall held no write at all (up to 3 attempts per round; the misses are counted in the summary).
 * users (--workload users, implies --auth: every tsdbd starts with a login, the cluster with a superuser made by the CLI;
 * tests/jepsen/cluster_users.h has the design and the checks): an admin thread adds, drops and re-adds users and changes
 * their passwords and grants through random members, one prober per member logs in and reads as them; an acknowledged
 * change must hold on every member that is bound by it (not one that was paused or cut off, a restarted one only after its
 * barrier), through kill, power, partition and pause. The server mutants TSDB_CLUSTER_MUTANT=dropnotcommitted and
 * TSDB_AUTH_MUTANT=loginbeforecatchup must fail it (`make jepsen-cluster-selftest`).
 *
 * ec (--ec K+M, with kv, kv-via or classes; design-cluster-data.md 10.3, tests/jepsen/cluster_ec.h has the design and the
 * checks): kvr is an erasure-coded volume (VOLUME_ADD_EC, m = 2: 3 replicas), every node has two `--disk PATH:hdd`
 * stores made with `tsdb disk init PATH:hdd`, --metrics-port auto and a short settle grace. The keys
 * of kv are back-dated (2023), so their partition is past the grace and settles while the writers go on with late rows.
 * Extra nemeses: partial (a stripe member cut from the metadata leader only), diskloss (a node's chunk stores removed
 * and made again empty), rot (bytes flipped in a chunk at rest). Extra checks: no DIVERGED volume (/metrics, polled all
 * run) in a run without rot or disk loss, the settles counted (.ec parts on the replicas) when tsdbd settles, and the
 * final answers equal from every ISR member in turn as the leader.
 *
 * Selftest (--selftest-checker, --mutant NAME; each must fail, `make jepsen-cluster-selftest`): foreign-pid (a port file that names another
 * pid), takeover (a stale table, a foreign server on the node's old port, and a client that skips th_owns_port),
 * takeover-checked (the same with the check: refused, the run passes), noop-partition, unfired (an armed crash point
 * nobody placed), idle (a nemesis that sleeps through its naps), lost-write (a write missing from the final state), nokill, nopause,
 * nodelay and noreset (a kill, pause or delay that does nothing, a heal that resumes held links: the run fails),
 * nolongdown (longdown's node is back after 300 ms: no round takes a snapshot, the run fails), nosnapdone (rebuild's
 * check of the snapshot's mark sees none: the run fails),
 * rep-lost-write (kv: an acknowledged write missing from one replica's directory, also under midcommit),
 * rep-half-batch (kv: half of an
 * acknowledged large write of the filler missing from one replica's directory).
 *
 * Exit status: 0 ok, 1 a violation or a failed expectation, 2 the harness itself could not run.
 */
#define _GNU_SOURCE
#include "tsdb_client.h"
#include "chunk.h"
#include "cluster.h"
#include "crashpt.h"
#include "cupgrade.h"
#include "cvol_check.h"
#include "disk.h"
#include "harness.h"
#include "meta.h"
#include "tsdb.h"
#include "users.h"
#include "outagefs_ctl.h"

#include <arpa/inet.h>
#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <ftw.h>
#include <inttypes.h>
#include <limits.h>
#include <math.h>
#include <netinet/in.h>
#include <poll.h>
#include <pthread.h>
#include <signal.h>
#include <stdarg.h>
#include <stdatomic.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/prctl.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/statvfs.h>
#include <sys/wait.h>
#include <time.h>

#define MAXN 48
#define KEYS 40
#define KV_BASE_TS 1700000000000LL
#define RAFT_LEADER_ROLE 3
#define POWER_EXIT 99

extern char **environ;

/* ------------------------------------------------------------------ options, clock, randomness */

static int nn = 5;
static int seconds = 30;
static uint64_t seed = 1;
static const char *opt_dir = "/var/tmp/tsdb-jepsen-cluster";
static const char *crashfs_so;
static const char *mutant = "";
static char rundir[PATH_MAX - 64], secret_path[PATH_MAX];
static uint8_t secret[128];
static size_t secret_len;
static int want_meta = 1, want_kv = 1;
static int want_rep, want_classes; /* workloads kv and classes: one volume of 3 replicas, written through its leader */
static int want_via;               /* workload kv-via: kv, with the clients on entry nodes (forwarding), RYW, fwdstall */
static int want_lossy;             /* workload lossy: dedicated 3-replica volume with lossy toggles (cluster_lossy.h) */
static int want_ec_k, want_ec_m; /* --ec K+M: kvr is an erasure-coded volume (cluster_ec.h) */
static int r10_convert_on, r10_need_ec; /* --convert A:B: live redundancy conversion on kvr (cluster_r10.h) */
static void r10_poll_conv(void);
static char opt_upgrade_bin[PATH_MAX]; /* --upgrade-bin PATH (target bump tsdbd for --nemesis upgrade) */
static char opt_upgrade_cli[PATH_MAX]; /* --upgrade-cli PATH (default sibling of --upgrade-bin or build/tsdb) */
static uint32_t upg_view_max_level;    /* probed target level for view_get() snapshot decoding */
static char opt_geometry[16];    /* --geometry 4+2|8+2|8+4|16+4|r3 (D24) */
static _Atomic uint64_t kv_why_full;
static _Atomic unsigned r9_local_faults;
static char r9_local_fault_msg[256];
static int r9_loss_expected;
/* nem_rebuild removes a member's volume directory and restarts it: that member refuses the volume (LOCAL_FAULT, reason
 * refused) until `replica reset` made it again. Only that member and volume, only while the round runs and for a few
 * seconds of heartbeats after it, are not counted as a replica that stopped by itself. */
static _Atomic uint32_t rebuild_excuse_node, rebuild_excuse_vol;
static _Atomic int64_t rebuild_excuse_until_ms; /* 0: none; INT64_MAX: the round is running */
static _Atomic unsigned rebuild_excused;
static int want_auth, want_users; /* --auth: every tsdbd requires a login (a superuser from the init); workload users */
static const char *opt_peer_rdma; /* --peer-rdma auto|on|off (NULL: tsdbd default) */
static int opt_peer_rdma_pool_mb; /* --peer-rdma-pool-mb N (0: tsdbd default) */
static const char *opt_peer_rdma_dev; /* --peer-rdma-device DEV[:PORT] */
static void ju_fault(int i);      /* cluster_users.h: the nemeses tell the users workload which members may lag */
static void ju_cut_done(const uint8_t in[MAXN][MAXN], int n); /* the members the cuts leave in step stop being exempt */
static void ju_settled(void);
static struct meta_settings S;
static _Atomic uint64_t ec_replaces; /* --ec: the kv writers' replaces of one key (cluster_ec.h) */
static int ec_settles; /* this build + tsdbd settles ec volumes (TSDB_EC compiled in, chunk stores supported) */
static void ec_add_kvr(void);
static void rmtree(const char *path);

enum {
    N_KILL = 1u << 0, N_PARTITION = 1u << 1, N_PAUSE = 1u << 2, N_MIDCOMMIT = 1u << 3, N_POWER = 1u << 4,
    N_FWDSTALL = 1u << 5, N_KILL2 = 1u << 6, N_SLOW = 1u << 7, N_LONGDOWN = 1u << 8, N_REBUILD = 1u << 9,
    N_CHURN = 1u << 10, N_PARTIAL = 1u << 11, N_DISKLOSS = 1u << 12, N_ROT = 1u << 13, /* --ec runs (cluster_ec.h) */
    N_RDMA_QPERR = 1u << 14, /* mid-stream RDMA QP error via TSDB_PLRDMA_TEST=qperr_file=... */
    N_ROTPARITY = 1u << 15, N_ROTCOLD = 1u << 16, N_ROTYOUNG = 1u << 17, N_ROTTHENM = 1u << 18, /* R12 scrub/repair/heal */
    /* R9 failure handling, rebuild, return, backpressure and multi-fault nemeses (cluster_r9.h) */
    N_OUT = 1u << 19, N_BACK = 1u << 20, N_TWO = 1u << 21, N_MFAIL = 1u << 22, N_M1 = 1u << 23,
    N_SLOWLOSS = 1u << 24, N_HOLD = 1u << 25, N_STRIPESET = 1u << 26, N_FULL = 1u << 27,
    /* R13 two-class disks and disk nemeses (cluster_r13.h, §15.9, D21) */
    N_HDDEIO = 1u << 28, N_NVMESTUCK = 1u << 29, N_DISKBACK = 1u << 30
};
#define N_NVMEFILL (1ULL << 31) /* bit 31: defined outside enum so all enumerators fit in ISO C int */
#define N_UPGRADE  (1ULL << 32) /* P2 rolling upgrade nemesis (cluster_upgrade.h) */
#define N_BACKUP   (1ULL << 33) /* P3 cluster backup + end-of-run restore oracle (cluster_backup.h) */
#define N_CLOCKJUMP (1ULL << 34) /* P6 clockjump nemesis (cluster_clockjump.h) */
#define NNEM 35
#define N_R12_EC (N_ROTPARITY | N_ROTCOLD | N_ROTTHENM)
#define N_R12 (N_R12_EC | N_ROTYOUNG)
#define N_EC_ROT (N_ROT | N_R12_EC)
#define N_R9_EC (N_MFAIL | N_M1 | N_STRIPESET)
#define N_R9 (N_OUT | N_BACK | N_TWO | N_MFAIL | N_M1 | N_SLOWLOSS | N_HOLD | N_STRIPESET | N_FULL)
#define N_R13 (N_HDDEIO | N_NVMESTUCK | N_DISKBACK | N_NVMEFILL)
#define N_EC (N_PARTIAL | N_DISKLOSS | N_EC_ROT | N_R9_EC)
#define N_R4_KV (N_LONGDOWN | N_REBUILD | N_CHURN) /* these need kvr: workload kv, kv-via or classes */

/* R4's nemeses and the tracks they need. `built`: that track is on main (flip it when it merges; the run is refused
 * with a line until then, never skipped silently). JEPSEN_R4_TRY=1 runs a refused nemesis anyway (the track owner's
 * first run). Their cases of crash points follow crashpt.h, not this table. */
static const struct r4nem {
    const char *name;
    int bit, built;
    const char *needs;
} r4nem[] = {{"kill2", N_KILL2, 1, "nothing new"},
             {"slow", N_SLOW, 1, "nothing new in tsdbd (the outagefs shim: --outagefs build/liboutagefs.so)"},
             {"longdown", N_LONGDOWN, 1, "r4-xferlink and r4-xferinst (a snapshot for a replica past repl_retain_s)"},
             {"rebuild", N_REBUILD, 1, "r4-setchg and r4-xferinst (replica reset, rebuilt by a snapshot)"},
             {"churn", N_CHURN, 1, "r4-transfer, r4-setchg and r4-move (volume transfer, volume move --log)"}};
#define NR4NEM ((int)(sizeof r4nem / sizeof r4nem[0]))
/* r4-replay (the replay start apart from the log start, D17): a classes run keeps the default caps and the switches no
 * longer wait for them (cls_defer_s 0: the replay floor is the members' replay start, past their kept segments, which a
 * flush after the promotion raises within seconds). 0 puts back the cap of repl_retain_s at CLASSES_RETAIN_S. */
#define R4_REPLAY_ON_MAIN 1
static int opt_retain_s = -1;     /* --retain-s: repl_retain_s of the cluster (-1: as the run needs) */
static int retain_eff;            /* the repl_retain_s the cluster is made with (0: the default caps) */
static int cls_defer_s;           /* how long a promoted writer's class switches wait for the members' log start */
static const char *outagefs_so;   /* --outagefs: the shim under every server (the slow nemesis) */
static int use_outagefs;
static const char *clockjump_so;  /* --clockjump: the clock-jump shim (the clockjump nemesis) */
static int use_clockjump;
static char clockjump_auto_buf[PATH_MAX];
static uint64_t nemeses = N_KILL | N_PARTITION | N_PAUSE | N_MIDCOMMIT;

static int64_t now_ns(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (int64_t)ts.tv_sec * 1000000000LL + ts.tv_nsec;
}
static int64_t now_ms(void) { return now_ns() / 1000000; }

/* JEPSEN_TRACE=1: the nemesis's actions and kvr's leader changes, stamped with CLOCK_MONOTONIC ms (one clock for every
 * process of the host), and the node and times of the operations a stale or non-monotonic read involves */
static int trace_on;
static void ev(const char *fmt, ...) __attribute__((format(printf, 1, 2)));
static void ev(const char *fmt, ...)
{
    if (!trace_on)
        return;
    char b[512];
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(b, sizeof b, fmt, ap);
    va_end(ap);
    fprintf(stderr, "jepsen-cluster: [%lld] %s\n", (long long)now_ms(), b);
}

static uint64_t mix(uint64_t x)
{
    x += 0x9e3779b97f4a7c15ULL;
    x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9ULL;
    x = (x ^ (x >> 27)) * 0x94d049bb133111ebULL;
    return x ^ (x >> 31);
}
static uint64_t rng_state;
static uint64_t rnd(void) { return rng_state = mix(rng_state); }
static int rnd_range(int lo, int hi) { return lo + (int)(rnd() % (uint64_t)(hi - lo + 1)); } /* control thread only */

/* ------------------------------------------------------------------ the node table */

#define R13_MAX_DISKS 8
struct node_disk {
    char path[PATH_MAX + 32];
    char cls[8];            /* "nvme", "ssd", "hdd" */
    uint8_t store_id[16];
    char hex[33];
    int is_fast;
};

static int r13_disks_on;                /* --disks nvme,hdd... */
static char r13_disk_spec[128];         /* raw --disks spec */
static char r13_disk_cls[R13_MAX_DISKS][8];
static int r13_ndisks_cfg;
static const char *opt_hdd_dir;         /* --hdd-dir DIR (optional second prefix for :hdd disks) */
static char hdd_rundir[PATH_MAX - 48];  /* <opt_hdd_dir>/run.XXXXXX or <rundir>/hdd */
static int opt_hdd_slow_ms = 4;         /* --hdd-slow-ms MS (outagefs seek latency on :hdd) */
static double opt_hdd_rate_mb = 150.0;  /* --hdd-rate-mb MB (outagefs throughput cap on :hdd) */
static int opt_diskback_hold_s;         /* --diskback-hold-s S (0: scaled 5-8 s) */
static int opt_rebuild_after_s;         /* --rebuild-after-s S (0: default/scaled) */

/* ---- P6 72-hour soak options */
static int soak_on;
static double soak_hours;
static int soak_seconds;
static int soak_rate = 1000;            /* --rate R (rows/s across soak volumes) */
static int soak_fault_s = -1;           /* --soak-fault-s S (-1: 20..40 min; 0: none) */
static int soak_sample_s = 60;          /* --soak-sample-s S (resource + metrics sampler) */
static int soak_log_s = 600;            /* --soak-log-s S (state summary interval) */
static int soak_prepare_s = -1;         /* --soak-prepare-s S (-1: 43200s = 12h; 0: off) */
static int soak_backup_s = -1;          /* --soak-backup-s S (-1: 21600s = 6h; 0: off) */
static int soak_restore_s = -1;         /* --soak-restore-s S (-1: 86400s = 24h; 0: off) */
static int soak_redund_s = -1;          /* --soak-redund-s S (-1: random hour in 72h; 0: off) */
static const char *soak_mutant = "";    /* --soak-mutant leakseries|lostwrite|noretention; slowwrite and slowread are honest runs with a slow write and a slow read, smallring one whose record ring forgets while the check looks for the leader; nowindow reads no window; onlyrebuild draws only the rebuild fault, rebuildmoved too, whose first round loses the replica to a move */
/* A soak on a machine whose transparent huge pages are "always" (AlmaLinux's default; docs/cluster-operations.md asks for
 * madvise): the kernel fills the sparse heaps of malloc's arenas up with 2 MiB pages, a few every 10 s, for as long as it
 * finds some. One server went from 115 to 371 MB in 8 minutes that way, 322 of them in huge pages, and stayed below 175
 * with a single arena. The memory check would call it a leak, and a leak of tsdbd could hide in it: the soak's servers run
 * as on a machine set up as documented, or without any huge pages where the kernel cannot tell the two apart. */
static int soak_thp_off;
static int thp_is_always(void)
{
    char b[128] = "";
    FILE *f = fopen("/sys/kernel/mm/transparent_hugepage/enabled", "r");
    if (!f)
        return 0;
    const int on = fgets(b, sizeof b, f) && strstr(b, "[always]");
    fclose(f);
    return on;
}
static void soak_no_huge_pages(void) /* in the child, before the exec, which keeps it */
{
    if (prctl(PR_SET_THP_DISABLE, 1UL, 1UL << 1, 0UL, 0UL) != 0) /* PR_THP_DISABLE_EXCEPT_ADVISED, Linux 6.18 */
        (void)prctl(PR_SET_THP_DISABLE, 1UL, 0UL, 0UL, 0UL);
}
static int soak_only_rebuild(void) { return !strcmp(soak_mutant, "onlyrebuild") || !strcmp(soak_mutant, "rebuildmoved"); }
static const char *soak_check_csv;      /* --soak-check-csv FILE (standalone drift checker) */
static int64_t soak_partition_ms = 60000;
static int64_t soak_retain_ms = 300000;
/* Wall time (ms) up to which a forward clock jump may have moved some tsdbd's retention clock, which never goes back:
 * rows of the soak's stream and bulk series younger than the retention may legitimately be gone until real time has
 * caught up, so the soak's rows check stays out of that window (nem_clockjump raises it; the rows check reads it). */
static _Atomic int64_t soak_clock_ceiling_ms;
static void soak_clock_ceiling_raise(int64_t forward_ms)
{
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    int64_t to = (int64_t)ts.tv_sec * 1000LL + ts.tv_nsec / 1000000LL + forward_ms + 10000; /* + the hold and slack */
    int64_t cur = atomic_load(&soak_clock_ceiling_ms);
    while (to > cur && !atomic_compare_exchange_weak(&soak_clock_ceiling_ms, &cur, to)) {
    }
}

struct node {
    pid_t pid;      /* 0: not running */
    int cport;      /* the client port of the running server, from its port file */
    int pport;      /* its real peer port */
    int cport_stale; /* --mutant takeover: the client port the workload clients keep using (0: use cport) */
    int paused;
    int proxy_fd, proxy_port;
    int starts, armed_hit;
    int64_t proc_ns; /* when the running process was forked (now_ns); the users workload tells a restart by it */
    _Atomic uint32_t id; /* member id, 0 until it joined */
    char dir[PATH_MAX + 16], log[PATH_MAX + 32];
    char chunk[2][PATH_MAX + 32]; /* --ec: the node's two chunk stores ("" until made after the cluster has member ids) */
    struct node_disk disks[R13_MAX_DISKS]; /* --disks: configured multi-class disks */
    int ndisks;
    char role[16];  /* --soak: "compute", "both", "storage" (empty: omit --role) */
    char usage_file[PATH_MAX + 32]; /* R13 nvmefill: TSDB_DISK_USAGE_FILE */
    int mport;                    /* its metrics port (--ec), from its port file */
    char octl[PATH_MAX + 32]; /* the outagefs shim's control socket of this node (--outagefs: the slow nemesis) */
    char cjctl[PATH_MAX + 32]; /* the clockjump shim's mmap control file (--clockjump: the clockjump nemesis) */
    struct clockjump_shm *cjshm;
    int64_t cj_boot_off_ns;   /* cumulative monotonic CLOCK_BOOTTIME forward offset for this node */
    int dead_for_good;        /* R9: killed permanently by `out` or declared DESTROYED by `m1` */
    int sfill_pause_override; /* R9: >= 0 overrides default pause_after for TSDB_SFILL_TEST (-1: default) */
    _Atomic uint64_t peak_rss_kb; /* highest VmHWM/VmRSS seen for this node across the run */
    _Atomic unsigned peak_fds;    /* highest open fd count seen for this node across the run */
    char bin_path[PATH_MAX];      /* --bin-for N PATH or swapped binary during upgrade ("" -> TSDBD / ./build/tsdbd) */
};
static struct node nodes[MAXN];
static void node_vol_dir(int node, uint32_t vol, char *out, size_t cap);
static void r13_apply_hdd_profile(int i);
static pthread_mutex_t tbl_mu = PTHREAD_MUTEX_INITIALIZER;
static _Atomic int stopping;

static void node_snap(int i, pid_t *pid, int *cport, int *pport)
{
    pthread_mutex_lock(&tbl_mu);
    if (pid)
        *pid = nodes[i].pid;
    if (cport)
        *cport = nodes[i].cport;
    if (pport)
        *pport = nodes[i].pport;
    pthread_mutex_unlock(&tbl_mu);
}

static int node_paused(int i)
{
    pthread_mutex_lock(&tbl_mu);
    int p = nodes[i].paused;
    pthread_mutex_unlock(&tbl_mu);
    return p;
}

static int idx_of_id(uint32_t id)
{
    if (!id)
        return -1;
    for (int i = 0; i < nn; i++)
        if (atomic_load(&nodes[i].id) == id)
            return i;
    return -1;
}

/* signals only a child this run started: never pid 0 or -1 (AGENTS.md) */
static int signal_child(pid_t pid, int sig)
{
    if (pid <= 0)
        return -1;
    return kill(pid, sig);
}

static void kill_everything(void)
{
    for (int i = 0; i < nn; i++)
        if (nodes[i].pid > 0) {
            signal_child(nodes[i].pid, SIGCONT);
            signal_child(nodes[i].pid, SIGKILL);
        }
}

static void rmtree(const char *path);
static int keep_run = 1;

static void die(int code, const char *fmt, ...)
{
    static int dying;
    if (dying++)
        _exit(code);
    va_list ap;
    va_start(ap, fmt);
    fprintf(stderr, "jepsen-cluster: FAIL: ");
    vfprintf(stderr, fmt, ap);
    fprintf(stderr, "\n  (seed %" PRIu64 ", nemeses %" PRIu64 ", logs of the nodes in %s)\n", seed, nemeses, rundir);
    va_end(ap);
    atomic_store(&stopping, 1);
    kill_everything();
    exit(code);
}

/* ------------------------------------------------------------------ the proxy */

static _Atomic uint8_t cut[MAXN][MAXN];       /* [from][to]: the bytes of that direction are held */
static _Atomic uint32_t delay_ms[MAXN][MAXN]; /* [from][to]: each run of bytes waits this long first */
static _Atomic uint64_t fwd[MAXN][MAXN];      /* bytes forwarded [from][to] */
static _Atomic uint64_t held_links, reset_links, delayed_bytes, unmapped_links;
static _Atomic int table_ready; /* every member's id is in the node table (set when the setup is done) */

struct run {
    uint8_t *p;
    size_t len, off;
    int64_t due;
};
struct dirq {
    struct run *r;
    size_t n, cap, head, bytes;
};
static void dq_push(struct dirq *q, const uint8_t *p, size_t len, int64_t due)
{
    if (q->n == q->cap) {
        q->cap = q->cap ? q->cap * 2 : 16;
        q->r = realloc(q->r, q->cap * sizeof *q->r);
        if (!q->r)
            die(2, "out of memory in the proxy");
    }
    uint8_t *c = malloc(len);
    if (!c)
        die(2, "out of memory in the proxy");
    memcpy(c, p, len);
    q->r[q->n++] = (struct run){c, len, 0, due};
    q->bytes += len;
}
static void dq_free(struct dirq *q)
{
    for (size_t i = q->head; i < q->n; i++)
        free(q->r[i].p);
    free(q->r);
}

struct pc {
    int a, dst;
};
#define PROXY_QCAP (256 * 1024)

static uint32_t le32(const uint8_t *p) { return p[0] | (uint32_t)p[1] << 8 | (uint32_t)p[2] << 16 | (uint32_t)p[3] << 24; }

static void *pconn(void *arg)
{
    struct pc *pc = arg;
    int a = pc->a, dst = pc->dst, b = -1, src = -1, held = 0, eof[2] = {0, 0}, reset = 0, counted = 0;
    uint32_t hid = 0;
    free(pc);
    struct dirq q[2];
    memset(q, 0, sizeof q);
    uint8_t buf[16384];
    size_t hl = 0, need = 0;
    int64_t t0 = now_ms();
    /* the plaintext HELLO: [u32 len][u8 type 1][magic u32][version u8][node id u32]... */
    while (!atomic_load(&stopping) && !(need && hl >= need)) {
        struct pollfd pf = {a, POLLIN, 0};
        int r = poll(&pf, 1, 50);
        if (r < 0 && errno != EINTR)
            goto out;
        if (r > 0) {
            ssize_t n = recv(a, buf + hl, 512 - hl, 0);
            if (n <= 0)
                goto out;
            hl += (size_t)n;
            if (hl >= 4) {
                need = 4 + (size_t)le32(buf);
                if (need > 512 || need < 14)
                    goto out;
            }
        }
        if (now_ms() - t0 > 5000)
            goto out;
    }
    if (atomic_load(&stopping))
        goto out;
    if (buf[4] == 1) { /* F_HELLO */
        hid = le32(buf + 10);
        src = idx_of_id(hid);
    }
    dq_push(&q[0], buf, hl, now_ms() + (src >= 0 ? atomic_load(&delay_ms[src][dst]) : 0));
    while (!atomic_load(&stopping)) {
        /* a node just added dials with the id the cluster gave it before the harness has read it: look again, and
         * only a member still unknown once the table is complete is a link nobody could cut or see */
        if (src < 0 && hid) {
            src = idx_of_id(hid);
            if (src < 0 && atomic_load(&table_ready) && !counted) {
                counted = 1;
                atomic_fetch_add(&unmapped_links, 1);
            }
        }
        int cf = src >= 0 && atomic_load(&cut[src][dst]), cb = src >= 0 && atomic_load(&cut[dst][src]);
        if (cf || cb) {
            if (!held)
                atomic_fetch_add(&held_links, 1);
            held = 1;
        } else if (held) { /* healed: what was held is gone, both sockets are reset */
            if (!strcmp(mutant, "noreset")) { /* planted: the held bytes are delivered after the heal instead */
                held = 0;
            } else {
                reset = 1;
                break;
            }
        }
        int64_t now = now_ms();
        if (b < 0 && !cf && q[0].head < q[0].n) { /* the first byte that may pass: dial the node's real peer port */
            pid_t pid;
            int pp;
            node_snap(dst, &pid, NULL, &pp);
            if (pid <= 0 || pp <= 0)
                break;
            b = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
            struct sockaddr_in sa = {.sin_family = AF_INET, .sin_port = htons((uint16_t)pp)};
            sa.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
            if (b < 0 || connect(b, (struct sockaddr *)&sa, sizeof sa) != 0)
                break;
            if (!th_owns_port(pid, pp)) /* the node may be gone and its port another process's */
                break;
            fcntl(b, F_SETFL, fcntl(b, F_GETFL) | O_NONBLOCK);
            /* re-check cut after connect + th_owns_port (which scans /proc and can outlast net_cut_done's settle) */
            cf = src >= 0 && atomic_load(&cut[src][dst]);
            cb = src >= 0 && atomic_load(&cut[dst][src]);
            if (cf || cb) {
                if (!held)
                    atomic_fetch_add(&held_links, 1);
                held = 1;
            }
        }
        for (int d = 0; d < 2; d++) {
            int blocked = d == 0 ? cf : cb, out = d == 0 ? b : a;
            while (!blocked && out >= 0 && q[d].head < q[d].n && q[d].r[q[d].head].due <= now) {
                if (src >= 0 && atomic_load(&cut[d == 0 ? src : dst][d == 0 ? dst : src]))
                    break;
                struct run *r = &q[d].r[q[d].head];
                ssize_t n = send(out, r->p + r->off, r->len - r->off, MSG_NOSIGNAL | MSG_DONTWAIT);
                if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK))
                    break;
                if (n < 0)
                    goto out;
                if (src >= 0)
                    atomic_fetch_add(&fwd[d == 0 ? src : dst][d == 0 ? dst : src], (uint64_t)n);
                r->off += (size_t)n;
                q[d].bytes -= (size_t)n;
                if (r->off == r->len) {
                    free(r->p);
                    q[d].head++;
                }
            }
            if (eof[d] && q[d].head == q[d].n && !blocked)
                goto out;
        }
        struct pollfd pfd[2];
        int fdidx[2], np = 0;
        for (int d = 0; d < 2; d++) {
            int in = d == 0 ? a : b, blocked = d == 0 ? cf : cb;
            if (in < 0)
                continue;
            pfd[np].fd = in;
            pfd[np].events = (!blocked && !eof[d] && q[d].bytes < PROXY_QCAP) ? POLLIN : 0;
            pfd[np].revents = 0;
            fdidx[np++] = d;
        }
        if (poll(pfd, (nfds_t)np, 10) < 0 && errno != EINTR)
            break;
        now = now_ms();
        for (int k = 0; k < np; k++) {
            int d = fdidx[k];
            if (pfd[k].revents & POLLIN) {
                ssize_t n = recv(pfd[k].fd, buf, sizeof buf, MSG_DONTWAIT);
                if (n == 0)
                    eof[d] = 1;
                else if (n < 0 && errno != EAGAIN && errno != EINTR)
                    goto out;
                else if (n > 0) {
                    int from = d == 0 ? src : dst, to = d == 0 ? dst : src;
                    uint32_t dl = from >= 0 && to >= 0 ? atomic_load(&delay_ms[from][to]) : 0;
                    if (dl)
                        atomic_fetch_add(&delayed_bytes, (uint64_t)n);
                    dq_push(&q[d], buf, (size_t)n, now + dl);
                }
            } else if (pfd[k].revents & (POLLHUP | POLLERR)) {
                eof[d] = 1;
                if (q[d].head == q[d].n)
                    goto out;
            }
        }
    }
out:
    if (reset) {
        struct linger lg = {1, 0};
        setsockopt(a, SOL_SOCKET, SO_LINGER, &lg, sizeof lg);
        if (b >= 0)
            setsockopt(b, SOL_SOCKET, SO_LINGER, &lg, sizeof lg);
        atomic_fetch_add(&reset_links, 1);
    }
    close(a);
    if (b >= 0)
        close(b);
    dq_free(&q[0]);
    dq_free(&q[1]);
    return NULL;
}

static void *accept_thread(void *arg)
{
    int i = (int)(intptr_t)arg;
    while (!atomic_load(&stopping)) {
        struct pollfd pf = {nodes[i].proxy_fd, POLLIN, 0};
        if (poll(&pf, 1, 100) <= 0)
            continue;
        int a = accept4(nodes[i].proxy_fd, NULL, NULL, SOCK_CLOEXEC | SOCK_NONBLOCK);
        if (a < 0)
            continue;
        struct pc *pc = malloc(sizeof *pc);
        if (!pc) {
            close(a);
            continue;
        }
        *pc = (struct pc){a, i};
        pthread_t t;
        pthread_attr_t at;
        pthread_attr_init(&at);
        pthread_attr_setdetachstate(&at, PTHREAD_CREATE_DETACHED);
#if !defined(__SANITIZE_ADDRESS__) && !defined(__SANITIZE_THREAD__)
        pthread_attr_setstacksize(&at, 512 * 1024);
#endif
        if (pthread_create(&t, &at, pconn, pc) != 0) {
            close(a);
            free(pc);
        }
        pthread_attr_destroy(&at);
    }
    return NULL;
}

static void proxy_start(int i)
{
    int fd = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    struct sockaddr_in sa = {.sin_family = AF_INET};
    sa.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    socklen_t sl = sizeof sa;
    if (fd < 0 || bind(fd, (struct sockaddr *)&sa, sizeof sa) != 0 || listen(fd, 64) != 0 ||
        getsockname(fd, (struct sockaddr *)&sa, &sl) != 0)
        die(2, "proxy listener for node %d: %s", i, strerror(errno));
    nodes[i].proxy_fd = fd;
    nodes[i].proxy_port = ntohs(sa.sin_port);
    pthread_t t;
    pthread_create(&t, NULL, accept_thread, (void *)(intptr_t)i);
    pthread_detach(t);
}

/* the cut and delay matrices: a shape is a list of directed pairs */
static uint64_t cut_snap[MAXN][MAXN];
static uint8_t intended[MAXN][MAXN]; /* what the nemesis meant to cut: the check goes by this, not by the rules set */
static int cut_active;
static int cut_violations;
static int partitions_applied, partitions_planted_noop;

static void net_heal(void)
{
    if (cut_active) {
        /* the check: while a direction was cut, no byte went through it */
        for (int f = 0; f < nn; f++)
            for (int t = 0; t < nn; t++)
                if (f != t && intended[f][t] && atomic_load(&fwd[f][t]) != cut_snap[f][t]) {
                    cut_violations++;
                    fprintf(stderr, "jepsen-cluster: node %d -> node %d exchanged %" PRIu64
                            " bytes while the pair was cut\n", f, t, atomic_load(&fwd[f][t]) - cut_snap[f][t]);
                }
    }
    cut_active = 0;
    for (int f = 0; f < MAXN; f++)
        for (int t = 0; t < MAXN; t++) {
            atomic_store(&cut[f][t], 0);
            atomic_store(&delay_ms[f][t], 0);
            intended[f][t] = 0;
        }
}

/* cuts from -> to (and back when both); `planted` is --mutant noop-partition: nothing is applied, the check stays */
static void net_cut(int from, int to, int both)
{
    ju_fault(-1); /* a member behind a cut keeps the users it has (design-auth.md 12); net_cut_done frees those the cuts miss */
    intended[from][to] = 1;
    if (both)
        intended[to][from] = 1;
    if (!strcmp(mutant, "noop-partition")) { /* the planted no-op: the rules are never set */
        partitions_planted_noop++;
        return;
    }
    atomic_store(&cut[from][to], 1);
    if (both)
        atomic_store(&cut[to][from], 1);
}

/* after the rules are set: let what was in flight pass, then take the byte counts the check compares at the heal */
static void net_cut_done(void)
{
    cut_active = 1;
    partitions_applied++;
    ju_cut_done(intended, nn);
    usleep(200 * 1000);
    for (int f = 0; f < nn; f++)
        for (int t = 0; t < nn; t++)
            cut_snap[f][t] = atomic_load(&fwd[f][t]);
}

/* ------------------------------------------------------------------ starting, stopping and asking the nodes */

static int use_crashfs;
static _Atomic uint64_t crashfs_starts, crashfs_tears; /* node starts under crashfs, and those with CRASHFS_TEAR */

struct pfcopy {
    char from[PATH_MAX + 128], to[PATH_MAX + 128];
};
/* --mutant foreign-pid: what the node's port file says, with the pid of the harness instead of the node's */
static void *pf_rewriter(void *arg)
{
    struct pfcopy *c = arg;
    for (int i = 0; i < 6000 && !atomic_load(&stopping); i++) {
        FILE *f = fopen(c->from, "r");
        if (f) {
            int p = 0, pid = 0, m = 0, q = 0;
            int n = fscanf(f, "%d %d %d %d", &p, &pid, &m, &q);
            fclose(f);
            if (n >= 2) {
                FILE *o = fopen(c->to, "w");
                if (o) {
                    fprintf(o, "%d %d %d %d\n", p, (int)getpid(), m, q);
                    fclose(o);
                }
                break;
            }
        }
        usleep(2000);
    }
    free(c);
    return NULL;
}

/* Spawns node i (fork + execve); writes its portfile path to `seen` and fork time to `*t_fork_out`. */
static pid_t spawn_node(int i, const char *crash_at, char *seen, size_t seen_cap, int64_t *t_fork_out)
{
    struct node *n = &nodes[i];
    char pf[PATH_MAX + 128], flag[64], padv[64], state[PATH_MAX + 32], io[16];
    th_portfile(pf, sizeof pf, n->dir);
    snprintf(seen, seen_cap, "%s", pf);
    th_follow_me(flag, sizeof flag);
    snprintf(padv, sizeof padv, "127.0.0.1:%d", n->proxy_port);
    snprintf(state, sizeof state, "%s/state", n->dir);
    char bin_buf[PATH_MAX];
    pthread_mutex_lock(&tbl_mu);
    snprintf(bin_buf, sizeof bin_buf, "%s", n->bin_path[0] ? n->bin_path : (getenv("TSDBD") ? getenv("TSDBD") : "./build/tsdbd"));
    pthread_mutex_unlock(&tbl_mu);
    const char *bin = bin_buf;
    const char *argv[96];
    char rpool[24], darg[R13_MAX_DISKS][PATH_MAX + 48], pms[32];
    int na = 0;
    argv[na++] = "tsdbd";
    if (!want_auth) /* --auth (and the users workload): every node requires a login, as production does */
        argv[na++] = "--no-auth";
    argv[na++] = flag;
    if (!((r13_disks_on || soak_on) && n->ndisks > 0)) {
        argv[na++] = "--dir";
        argv[na++] = n->dir;
    } else {
        for (int k = 0; k < n->ndisks; k++) {
            snprintf(darg[k], sizeof darg[k], "%s:%s", n->disks[k].path, n->disks[k].cls);
            argv[na++] = "--disk";
            argv[na++] = darg[k];
        }
    }
    char role_arg[48];
    if (soak_on && n->role[0]) {
        if (!strcmp(n->role, "compute"))
            snprintf(role_arg, sizeof role_arg, "compute,coordinator");
        else if (!strcmp(n->role, "storage"))
            snprintf(role_arg, sizeof role_arg, "storage,coordinator");
        else
            snprintf(role_arg, sizeof role_arg, "compute,storage,coordinator");
    } else {
        snprintf(role_arg, sizeof role_arg, "compute,storage,coordinator");
    }
    argv[na++] = "--role";
    argv[na++] = role_arg;
    argv[na++] = "--port";
    argv[na++] = "0";
    argv[na++] = "--port-file";
    argv[na++] = pf;
    if (soak_on) {
        argv[na++] = "--peer-port";
        argv[na++] = "0";
    }
    argv[na++] = "--cluster";
    argv[na++] = "--cluster-secret-file";
    argv[na++] = secret_path;
    argv[na++] = "--state-dir";
    argv[na++] = state;
    argv[na++] = "--allow-shared-device";
    argv[na++] = "--peer-advertise";
    argv[na++] = padv;
    if (opt_peer_rdma) {
        argv[na++] = "--peer-rdma";
        argv[na++] = opt_peer_rdma;
    }
    if (opt_peer_rdma_pool_mb > 0) {
        snprintf(rpool, sizeof rpool, "%d", opt_peer_rdma_pool_mb);
        argv[na++] = "--peer-rdma-pool-mb";
        argv[na++] = rpool;
    }
    if (opt_peer_rdma_dev) {
        argv[na++] = "--peer-rdma-device";
        argv[na++] = opt_peer_rdma_dev;
    }
    int rdma_metrics = (opt_peer_rdma && strcmp(opt_peer_rdma, "off") != 0) || (nemeses & N_RDMA_QPERR);
    if (want_rep) { /* large writes from 500 rows (the filler's go to parts: the driver ships them) */
        argv[na++] = "--wal-max-batch-rows";
        argv[na++] = "500";
    }
    if (want_classes) { /* small partitions and granules, quick flushes and idle merges: classes switch (jepsen.c) */
        argv[na++] = "--partition-ms";
        argv[na++] = "2000";
        argv[na++] = "--granule-rows";
        argv[na++] = "512";
        argv[na++] = "--flush-interval-ms";
        argv[na++] = "500";
        argv[na++] = "--merge-idle-s";
        argv[na++] = "1";
    } else if (soak_on) {
        snprintf(pms, sizeof pms, "%" PRId64, soak_partition_ms);
        argv[na++] = "--partition-ms";
        argv[na++] = pms;
        argv[na++] = "--flush-interval-ms";
        argv[na++] = "500";
        argv[na++] = "--merge-idle-s";
        argv[na++] = "1";
    }
    int need_ec = want_ec_k || r10_need_ec || (soak_on && ec_settles);
    if (need_ec || rdma_metrics || (nemeses & (N_ROTYOUNG | N_R9 | N_R13 | N_CLOCKJUMP)) || opt_geometry[0] || r13_disks_on || soak_on) {
        argv[na++] = "--metrics-port";
        argv[na++] = "auto";
    }
    if ((nemeses & N_ROTYOUNG) && !need_ec && !want_classes && !soak_on) {
        argv[na++] = "--flush-interval-ms";
        argv[na++] = "500";
        argv[na++] = "--merge-idle-s";
        argv[na++] = "1";
    }
    if (need_ec) { /* the stores exist once the cluster has member ids (ec_stores_make); settles are quick */
        argv[na++] = "--ec-settle-grace-s";
        argv[na++] = "3";
        argv[na++] = "--ec-settle-force-s";
        argv[na++] = "5";
        argv[na++] = "--ec-settle-keep-s";
        argv[na++] = r10_convert_on ? "5" : soak_on ? "10" : "30";
        if ((nemeses & N_HOLD) || soak_on) {
            argv[na++] = "--ec-settle-wait-max-s";
            argv[na++] = "5";
        }
        argv[na++] = "--ec-cache-mb";
        argv[na++] = (soak_on && seconds <= 300) ? "1" : "16";
        if (!want_classes && !soak_on) {
            argv[na++] = "--flush-interval-ms";
            argv[na++] = "500";
            argv[na++] = "--merge-idle-s";
            argv[na++] = "1";
        }
        if (!r13_disks_on && !soak_on) {
            for (int k = 0; k < 2 && n->chunk[k][0]; k++) {
                snprintf(darg[k], sizeof darg[k], "%s:hdd", n->chunk[k]);
                argv[na++] = "--disk";
                argv[na++] = darg[k];
            }
        }
    }
    if (soak_on || ((need_ec || opt_geometry[0] || (nemeses & (N_R9 | N_R13)) || r13_disks_on || nn > 6) && i >= 2)) { /* D15/D24: epoll on all soak nodes (8 MB memlock) and on >2-node clusters */
        argv[na++] = "--io";
        argv[na++] = "epoll";
    } else if (getenv("TSDBD_IO") && *getenv("TSDBD_IO")) {
        snprintf(io, sizeof io, "%s", getenv("TSDBD_IO"));
        argv[na++] = "--io";
        argv[na++] = io;
    }
    argv[na] = NULL;
    /* the environment is built before the fork: a child of a threaded process may only call async-signal-safe functions */
    char *envp[512];
    int ne = 0;
    const char *orig_plrdma_test = getenv("TSDB_PLRDMA_TEST");
    for (char **e = environ; *e && ne < 490; e++)
        if (strncmp(*e, "TSDB_CLUSTER_TEST=", 18) && strncmp(*e, "TSDB_CRASH_AT=", 14) && strncmp(*e, "LD_PRELOAD=", 11) &&
            strncmp(*e, "CRASHFS_", 8) && strncmp(*e, "OUTAGEFS_", 9) && strncmp(*e, "CLOCKJUMP_CTL=", 14) &&
            strncmp(*e, "TSDB_CLUSTER_WRITES=", 20) && strncmp(*e, "TSDBD_TEST_FWD_STALL=", 21) &&
            (!(nemeses & N_RDMA_QPERR) || strncmp(*e, "TSDB_PLRDMA_TEST=", 17)))
            envp[ne++] = *e;
    char e1[256], e2[3 * PATH_MAX + 96], e3[PATH_MAX + 64], e4[64], e5[PATH_MAX + 64], e6[PATH_MAX + 64], e7[PATH_MAX + 64],
         e8[PATH_MAX + 256], e9[PATH_MAX + 96], e10[256], e11[PATH_MAX + 128], e12[PATH_MAX + 64], e13[PATH_MAX + 64],
         e14[PATH_MAX + 64];
    char *e6_dyn = NULL;
    if ((r13_disks_on || (nemeses & N_R13)) && !getenv("TSDBD_TEST_HEALTH")) {
        /* When rebuild_after_s is scaled down for short tests, also scale flap_recover_ms so round 3+ of
         * nvmestuck/diskback does not hit the 60 s production flap hold and prematurely trigger OUT. */
        if (S.rebuild_after_s < 120)
            envp[ne++] = "TSDBD_TEST_HEALTH=read=250,write=350,recover=800,fast=400,flap=1500";
        else
            envp[ne++] = "TSDBD_TEST_HEALTH=read=250,write=350,recover=800,fast=400";
    }
    if ((nemeses & N_NVMEFILL) && n->usage_file[0]) {
        snprintf(e12, sizeof e12, "TSDB_DISK_USAGE_FILE=%s", n->usage_file);
        envp[ne++] = e12;
    }
    if (nemeses & N_RDMA_QPERR) {
        if (orig_plrdma_test && *orig_plrdma_test)
            snprintf(e8, sizeof e8, "TSDB_PLRDMA_TEST=%s,qperr_file=%s/rdma_qperr", orig_plrdma_test, n->dir);
        else
            snprintf(e8, sizeof e8, "TSDB_PLRDMA_TEST=qperr_file=%s/rdma_qperr", n->dir);
        envp[ne++] = e8;
    }
    if (want_via || soak_on) { /* kv-via: the entry node stalls its forwards while this file exists (nem_fwdstall) */
        snprintf(e5, sizeof e5, "TSDBD_TEST_FWD_STALL=%s/fwd-stall", n->dir);
        envp[ne++] = e5;
    }
    if ((nemeses & N_BACKUP) && (nemeses & (N_KILL | N_PAUSE | N_PARTITION)) && !getenv("TSDB_CVOL_TEST")) /* nem_backup: hold a copy */
        envp[ne++] = "TSDB_CVOL_TEST=backup_hold_file=1";
    if (!want_rep && !want_lossy) /* the leader of a 1-replica cluster volume takes writes without the driver (kv-local) */
        envp[ne++] = "TSDB_CLUSTER_WRITES=1";
    {
        char ct[192] = "";
        if ((nemeses & N_CHURN) || soak_on)
            snprintf(ct + strlen(ct), sizeof ct - strlen(ct), "%svol_trace=1", ct[0] ? "," : "");
        if ((nemeses & N_ROTYOUNG) || soak_on)
            snprintf(ct + strlen(ct), sizeof ct - strlen(ct), "%sheal_cooldown_ms=2000", ct[0] ? "," : "");
        if ((nemeses & N_FULL) || soak_on)
            snprintf(ct + strlen(ct), sizeof ct - strlen(ct), "%sfill_pct_file=1", ct[0] ? "," : "");
        if (want_users) /* frequent metadata snapshots so restarts reload a non-empty users copy (catches barrierifempty) */
            snprintf(ct + strlen(ct), sizeof ct - strlen(ct), "%ssnap_every=20", ct[0] ? "," : "");
        if (ct[0]) {
            snprintf(e10, sizeof e10, "TSDB_CLUSTER_TEST=%s", ct);
            envp[ne++] = e10;
        }
    }
    if (want_users && !getenv("TSDB_AUTH_TEST")) { /* transient users-watch push failures (catches pushnoretry) */
        snprintf(e14, sizeof e14, "TSDB_AUTH_TEST=failpush_file=%s/n%d.failpush", rundir, i);
        envp[ne++] = e14;
    }
    if (want_ec_k && ((nemeses & (N_OUT | N_BACK)) || soak_on) && !getenv("TSDB_SFILL_TEST")) {
        int pa = n->sfill_pause_override >= 0 ? n->sfill_pause_override : ((nemeses & N_BACK) ? 1 : 0);
        snprintf(e11, sizeof e11, "TSDB_SFILL_TEST=obj_delay_ms=25,pause_after=%d:%s/n%d.sfill.pause", pa, rundir, i);
        envp[ne++] = e11;
    }
    if (((nemeses & N_R12_EC) || (soak_on && ec_settles && seconds <= 300)) && !getenv("TSDB_CHUNKSCRUB_TEST"))
        envp[ne++] = soak_on ? "TSDB_CHUNKSCRUB_TEST=interval_ms=1000" : "TSDB_CHUNKSCRUB_TEST=interval_ms=400";
    if (((nemeses & N_ROTYOUNG) || (soak_on && seconds <= 300)) && !getenv("TSDB_SCRUB_TEST"))
        envp[ne++] = soak_on ? "TSDB_SCRUB_TEST=interval_ms=1000" : "TSDB_SCRUB_TEST=interval_ms=400";
    if (r10_convert_on && !getenv("TSDB_ECGC_TEST"))
        envp[ne++] = "TSDB_ECGC_TEST=poll_ms=200,lifetime_s=2";
    if ((nemeses & N_ROTCOLD) || (soak_on && ec_settles)) {
        if (!getenv("TSDB_REPAIR_TEST")) {
            snprintf(e9, sizeof e9, "TSDB_REPAIR_TEST=pause_before_put=%s/repair.pause", rundir);
            envp[ne++] = e9;
        }
        if (!getenv("TSDB_ECGC_TEST"))
            envp[ne++] = "TSDB_ECGC_TEST=orphan_grace_ms=1000,poll_ms=200,lifetime_s=1";
    }
    if (crash_at) {
        snprintf(e1, sizeof e1, "TSDB_CRASH_AT=%s", crash_at);
        envp[ne++] = e1;
    }
    if (use_outagefs) { /* the slow nemesis or R13 per-disk outagefs (stacked before crashfs) */
        if (r13_disks_on && n->ndisks > 0) {
            size_t cap = (size_t)n->ndisks * (PATH_MAX + 40) + 32;
            e6_dyn = malloc(cap);
            if (!e6_dyn)
                die(2, "out of memory building OUTAGEFS_ROOTS");
            size_t off = (size_t)snprintf(e6_dyn, cap, "OUTAGEFS_ROOTS=");
            for (int k = 0; k < n->ndisks; k++)
                off += (size_t)snprintf(e6_dyn + off, cap - off, "%s%s", k ? ":" : "", n->disks[k].path);
            envp[ne++] = e6_dyn;
        } else {
            snprintf(e6, sizeof e6, "OUTAGEFS_ROOTS=%s", n->dir);
            envp[ne++] = e6;
        }
        snprintf(e7, sizeof e7, "OUTAGEFS_CTL=%s", n->octl);
        envp[ne++] = e7;
    }
    if (use_clockjump && n->cjctl[0]) {
        snprintf(e13, sizeof e13, "CLOCKJUMP_CTL=%s", n->cjctl);
        envp[ne++] = e13;
    }
    if (use_outagefs || use_crashfs || use_clockjump) {
        size_t off = (size_t)snprintf(e2, sizeof e2, "LD_PRELOAD=");
        int first = 1;
        /* Constructors run in the reverse of this order, and clockjump's opens a file: listed after the file shims it
         * ran before theirs had found the libc functions they call (a null call at startup with crashfs). */
        if (use_clockjump) {
            off += (size_t)snprintf(e2 + off, sizeof e2 - off, "%s", clockjump_so);
            first = 0;
        }
        if (use_outagefs) {
            off += (size_t)snprintf(e2 + off, sizeof e2 - off, "%s%s", first ? "" : ":", outagefs_so);
            first = 0;
        }
        if (use_crashfs)
            (void)snprintf(e2 + off, sizeof e2 - off, "%s%s", first ? "" : ":", crashfs_so);
        envp[ne++] = e2;
    }
    if (use_crashfs) {
        snprintf(e3, sizeof e3, "CRASHFS_ROOT=%s", n->dir);
        envp[ne++] = e3;
        /* a rewrite in place that never synced comes back old (KEEP_OLD), or old or new per sector and unsynced appends
         * torn (TEAR), as on a disk; crashfs's default zeroes it, which the Raft hard state's reader rightly takes for
         * rot (test_cluster hardslot; a kv power run, seed 1, 2026-11-17) */
        uint64_t k = atomic_fetch_add(&crashfs_starts, 1);
        if (mix(seed * 1009 + k) & 1) {
            envp[ne++] = "CRASHFS_TEAR=1";
            snprintf(e4, sizeof e4, "CRASHFS_SEED=%" PRIu64, mix(seed * 7919 + k) & 0x7fffffff);
            envp[ne++] = e4;
            atomic_fetch_add(&crashfs_tears, 1);
        } else
            envp[ne++] = "CRASHFS_REWRITE=old";
    }
    envp[ne] = NULL;
    int64_t t_fork = now_ns();
    pid_t pid = fork();
    if (pid < 0) {
        free(e6_dyn);
        die(2, "fork: %s", strerror(errno));
    }
    if (pid == 0) {
        int fd = open(n->log, O_WRONLY | O_CREAT | O_APPEND, 0644);
        if (fd >= 0)
            dup2(fd, 2);
        if (soak_thp_off)
            soak_no_huge_pages();
        /* lets dump_threads' gdb (not an ancestor of the node) attach under yama ptrace_scope 1; kept across exec */
        if (prctl(PR_SET_PTRACER, PR_SET_PTRACER_ANY, 0, 0, 0) != 0) {
        }
        execve(bin, (char *const *)argv, envp);
        _exit(127);
    }
    free(e6_dyn);
    if (!strcmp(mutant, "foreign-pid") && i == 1 && n->starts == 0) {
        struct pfcopy *c = malloc(sizeof *c);
        snprintf(c->from, sizeof c->from, "%s", pf);
        snprintf(seen, seen_cap, "%s.seen", pf);
        snprintf(c->to, sizeof c->to, "%s", seen);
        pthread_t t;
        pthread_create(&t, NULL, pf_rewriter, c);
        pthread_detach(t);
    }
    n->starts++;
    *t_fork_out = t_fork;
    return pid;
}

static void soak_write_targets_json(void);

static void record_node_up(int i, pid_t pid, int port, int mport, int pport, int64_t t_fork)
{
    struct node *n = &nodes[i];
    if (!pport)
        die(1, "node %d: the port file names no peer port", i);
    pthread_mutex_lock(&tbl_mu);
    n->pid = pid;
    n->cport = port;
    n->mport = mport;
    n->pport = pport;
    n->proc_ns = t_fork;
    n->paused = 0;
    pthread_mutex_unlock(&tbl_mu);
    if (soak_on)
        soak_write_targets_json();
    ev("node %d up, pid %d", i, (int)pid);
}

/* Starts node i. 0: it is up (the table has its ports, read from its port file and held by its pid). 1: it exited
 * before it listened, with *status as waitpid gave it (a crash point's 99). Anything else is a failed run. */
static int start_node(int i, const char *crash_at, int *status)
{
    char seen[PATH_MAX + 136];
    int64_t t_fork = 0;
    pid_t pid = spawn_node(i, crash_at, seen, sizeof seen, &t_fork);
    int port = th_await(seen, pid, 30000);
    if (port == TH_EXITED) {
        if (status)
            *status = th_status;
        return 1;
    }
    if (port <= 0) {
        signal_child(pid, SIGKILL);
        waitpid(pid, NULL, 0);
        die(1, "node %d: %s", i, th_why);
    }
    record_node_up(i, pid, port, th_mport, th_pport, t_fork);
    r13_apply_hdd_profile(i);
    return 0;
}

/* One non-blocking poll of `portfile` for `child` (parallel start_nodes_par). Returns >0 port (with *mport, *pport set),
 * 0 still waiting, TH_EXITED (reaped, *st set), or TH_BAD (foreign pid; why set). */
static int poll_portfile(const char *portfile, pid_t child, int *mport_out, int *pport_out, int *st_out, char *why,
                         size_t wn)
{
    int st = 0;
    if (waitpid(child, &st, WNOHANG) == child) {
        if (st_out)
            *st_out = st;
        return TH_EXITED;
    }
    FILE *f = fopen(portfile, "r");
    if (!f)
        return 0;
    int port = 0, pid = 0, mport = 0, pport = 0;
    int n = fscanf(f, "%d %d %d %d", &port, &pid, &mport, &pport);
    fclose(f);
    if (n < 2 || port <= 0)
        return 0;
    if (pid != (int)child) {
        snprintf(why, wn, "harness: %.240s names pid %d, but the server started here is pid %d", portfile, pid, (int)child);
        return TH_BAD;
    }
    if (!th_owns_port(child, port) || (n >= 3 && mport && !th_owns_port(child, mport)) ||
        (n == 4 && !th_owns_port(child, pport))) {
        if (waitpid(child, &st, WNOHANG) == child) {
            if (st_out)
                *st_out = st;
            return TH_EXITED;
        }
        snprintf(why, wn, "harness: port %d is not held by the server started here (pid %d)", port, (int)child);
        return 0;
    }
    *mport_out = n >= 3 ? mport : 0;
    *pport_out = n == 4 ? pport : 0;
    return port;
}

/* Starts all nn nodes in parallel: fork all first, then poll every port file together (up to 45 s). */
static void start_nodes_par(const char *crash_at)
{
    static char seen[MAXN][PATH_MAX + 136];
    pid_t pids[MAXN];
    int64_t tfork[MAXN];
    int ready[MAXN] = {0}, left = nn;
    char why[MAXN][512];
    memset(why, 0, sizeof why);
    for (int i = 0; i < nn; i++)
        pids[i] = spawn_node(i, crash_at, seen[i], sizeof seen[i], &tfork[i]);
    int64_t t0 = now_ms();
    while (left > 0 && now_ms() - t0 < 45000) {
        for (int i = 0; i < nn; i++) {
            if (ready[i])
                continue;
            int mp = 0, pp = 0, st = 0;
            int port = poll_portfile(seen[i], pids[i], &mp, &pp, &st, why[i], sizeof why[i]);
            if (port == TH_EXITED) {
                for (int j = 0; j < nn; j++)
                    if (!ready[j] && j != i) {
                        signal_child(pids[j], SIGKILL);
                        waitpid(pids[j], NULL, 0);
                    }
                die(1, "node %d exited with status 0x%x before it listened (log %s)", i, st, nodes[i].log);
            }
            if (port == TH_BAD) {
                for (int j = 0; j < nn; j++)
                    if (!ready[j]) {
                        signal_child(pids[j], SIGKILL);
                        waitpid(pids[j], NULL, 0);
                    }
                die(1, "node %d: %s", i, why[i]);
            }
            if (port > 0) {
                record_node_up(i, pids[i], port, mp, pp, tfork[i]);
                r13_apply_hdd_profile(i);
                ready[i] = 1;
                left--;
            }
        }
        if (left > 0)
            usleep(10000);
    }
    if (left > 0) {
        int bad = -1;
        for (int i = 0; i < nn; i++)
            if (!ready[i]) {
                if (bad < 0)
                    bad = i;
                signal_child(pids[i], SIGKILL);
                waitpid(pids[i], NULL, 0);
            }
        die(1, "node %d: %s", bad, why[bad][0] ? why[bad] : "wrote no port file within 45000 ms");
    }
}

/* Stops all nn nodes in parallel with SIGTERM and waits up to 20 s; returns the count of unclean stops. */
static int stop_nodes_par(void)
{
    pid_t pids[MAXN] = {0};
    int left = 0;
    for (int i = 0; i < nn; i++) {
        pthread_mutex_lock(&tbl_mu);
        pids[i] = nodes[i].pid;
        nodes[i].pid = 0;
        nodes[i].cport = nodes[i].pport = 0;
        int was_paused = nodes[i].paused;
        nodes[i].paused = 0;
        pthread_mutex_unlock(&tbl_mu);
        if (pids[i] <= 0)
            continue;
        if (was_paused)
            signal_child(pids[i], SIGCONT);
        signal_child(pids[i], SIGTERM);
        left++;
    }
    int unclean = 0;
    int64_t t0 = now_ms();
    while (left > 0 && now_ms() - t0 < 20000) {
        for (int i = 0; i < nn; i++) {
            if (pids[i] <= 0)
                continue;
            int st = 0;
            pid_t r = waitpid(pids[i], &st, WNOHANG);
            if (r == pids[i]) {
                if (!(WIFEXITED(st) && WEXITSTATUS(st) == 0)) {
                    fprintf(stderr, "jepsen-cluster: node %d did not stop cleanly on SIGTERM (status 0x%x)\n", i, st);
                    unclean++;
                }
                pids[i] = 0;
                left--;
            } else if (r < 0)
                die(2, "waitpid %d: %s", (int)pids[i], strerror(errno));
        }
        if (left > 0)
            usleep(10000);
    }
    for (int i = 0; i < nn; i++)
        if (pids[i] > 0) {
            fprintf(stderr, "jepsen-cluster: node %d did not stop within 20 s of SIGTERM: killed (log %s)\n", i, nodes[i].log);
            signal_child(pids[i], SIGKILL);
            waitpid(pids[i], NULL, 0);
            unclean++;
        }
    return unclean;
}

/* Stops node i with `sig` (SIGKILL, SIGTERM) and reaps it; the table forgets it first, so that nobody connects to a
 * port a dead node may have given up. Returns the wait status. */
static int stop_node(int i, int sig)
{
    pid_t pid;
    pthread_mutex_lock(&tbl_mu);
    pid = nodes[i].pid;
    nodes[i].pid = 0;
    nodes[i].cport = nodes[i].pport = 0;
    int was_paused = nodes[i].paused;
    nodes[i].paused = 0;
    pthread_mutex_unlock(&tbl_mu);
    if (pid <= 0)
        return 0;
    ev("node %d: signal %d to pid %d", i, sig, (int)pid);
    if (was_paused)
        signal_child(pid, SIGCONT);
    signal_child(pid, sig);
    /* a deadline: a node that hangs on SIGTERM (a thread that does not join) is a failed run with its log kept, not a
     * harness that never returns; SIGKILL comes after 20 s and the status then says so */
    int status = 0;
    int64_t t0 = now_ms();
    for (;;) {
        pid_t r = waitpid(pid, &status, WNOHANG);
        if (r == pid)
            return status;
        if (r < 0)
            die(2, "waitpid %d: %s", (int)pid, strerror(errno));
        if (now_ms() - t0 > 20000) {
            if (sig == SIGKILL)
                die(1, "node %d did not die from SIGKILL within 20 s (log %s)", i, nodes[i].log);
            fprintf(stderr, "jepsen-cluster: node %d did not stop within 20 s of signal %d: killed (log %s)\n", i, sig,
                    nodes[i].log);
            signal_child(pid, SIGKILL);
            if (waitpid(pid, &status, 0) != pid)
                die(2, "waitpid %d: %s", (int)pid, strerror(errno));
            return status;
        }
        usleep(10000);
    }
}

/* waits up to ms for node i to exit by itself (a power loss, a crash point): its wait status, or -1 when it did not */
static int await_exit(int i, int ms)
{
    pid_t pid;
    node_snap(i, &pid, NULL, NULL);
    int64_t t0 = now_ms();
    for (;;) {
        int st;
        pid_t r = waitpid(pid, &st, WNOHANG);
        if (r == pid) {
            pthread_mutex_lock(&tbl_mu);
            nodes[i].pid = 0;
            nodes[i].cport = nodes[i].pport = 0;
            nodes[i].paused = 0;
            pthread_mutex_unlock(&tbl_mu);
            ev("node %d (pid %d) exited by itself, status 0x%x", i, (int)pid, st);
            return st;
        }
        if (r < 0)
            die(2, "waitpid %d: %s", (int)pid, strerror(errno));
        if (now_ms() - t0 > ms)
            return -1;
        usleep(20000);
    }
}

static void pause_node(int i, int on)
{
    pid_t pid;
    pthread_mutex_lock(&tbl_mu);
    pid = nodes[i].pid;
    nodes[i].paused = on;
    pthread_mutex_unlock(&tbl_mu);
    ev("node %d: %s", i, on ? "paused" : "resumed");
    if (strcmp(mutant, "nopause")) /* nopause: planted, nothing is stopped */
        signal_child(pid, on ? SIGSTOP : SIGCONT);
}

/* the kernel's state letter of a process ('T': stopped), 0 when it cannot be read */
static char proc_state(pid_t pid)
{
    char path[64], buf[512];
    snprintf(path, sizeof path, "/proc/%d/stat", (int)pid);
    int fd = open(path, O_RDONLY | O_CLOEXEC);
    if (fd < 0)
        return 0;
    ssize_t n = read(fd, buf, sizeof buf - 1);
    close(fd);
    if (n <= 0)
        return 0;
    buf[n] = 0;
    char *p = strrchr(buf, ')');
    return p && p[1] == ' ' ? p[2] : 0;
}

/* waits up to ms for `pid` to be stopped (want = 1) or not (want = 0); 1 when it is so */
static int await_stopped(pid_t pid, int want, int ms)
{
    for (int t = 0; t <= ms; t += 20) {
        int stopped = proc_state(pid) == 'T' || proc_state(pid) == 't';
        if (stopped == want)
            return 1;
        usleep(20000);
    }
    return 0;
}

/* a node that is gone without the nemesis having asked for it is a failed run (SIGSEGV, fail-stop exit 1, an unplanned 99) */
static void check_unexpected_exits(void)
{
    for (int i = 0; i < nn; i++) {
        pid_t pid;
        node_snap(i, &pid, NULL, NULL);
        if (pid <= 0)
            continue;
        int st;
        if (waitpid(pid, &st, WNOHANG) == pid) {
            if (WIFEXITED(st))
                die(1, "node %d ended on its own with status %d, nobody asked it to (log %s)", i, WEXITSTATUS(st),
                    nodes[i].log);
            die(1, "node %d ended with signal %d, not a power loss (log %s)", i, WTERMSIG(st), nodes[i].log);
        }
    }
}

struct view {
    struct cluster_status st;
    struct meta_state m;
    uint8_t *raw;
};
static void view_free(struct view *v)
{
    cluster_status_free(&v->st);
    meta_free(&v->m);
    free(v->raw);
    memset(v, 0, sizeof *v);
}

/* why the last view_get of this thread failed: a settle that times out names it */
static _Thread_local char view_err[300];

/* STATUS of node i through its real peer port, as `tsdb cluster status` asks. 0, or -1 when it did not answer. */
static int view_get(int i, struct view *v, int timeout_ms)
{
    int pp;
    node_snap(i, NULL, NULL, &pp);
    memset(v, 0, sizeof *v);
    meta_init(&v->m);
    if (upg_view_max_level > (uint32_t)META_LEVEL)
        meta_set_max_level(&v->m, upg_view_max_level);
    if (pp <= 0) {
        snprintf(view_err, sizeof view_err, "no peer port");
        return -1;
    }
    char addr[48], err[256] = "";
    snprintf(addr, sizeof addr, "127.0.0.1:%d", pp);
    int rc = 0, ar;
    size_t len = 0;
    int64_t t0 = now_ms();
    if ((ar = cluster_admin(addr, secret, secret_len, CLUSTER_OP_STATUS, NULL, 0, timeout_ms, &rc, &v->raw, &len, err,
                            sizeof err)) != 0 ||
        rc != 0 || cluster_status_parse(v->raw, len, &v->st) != 0) {
        snprintf(view_err, sizeof view_err, "%s after %" PRId64 " ms (%s)",
                 ar ? "no reply" : rc ? "rc != 0" : "a reply that does not parse", now_ms() - t0,
                 ar ? err : rc ? "admin error" : "status");
        free(v->raw);
        meta_free(&v->m);
        memset(v, 0, sizeof *v);
        return -1;
    }
    if (v->st.image_len && meta_snapshot_decode(&v->m, v->st.image, v->st.image_len) != META_OK) {
        snprintf(view_err, sizeof view_err, "an image of %zu bytes that does not decode", (size_t)v->st.image_len);
        view_free(v);
        return -1;
    }
    return 0;
}

static int admin_real(int i, int op, const void *req, size_t rl, int follow, int timeout_ms)
{
    int pp;
    node_snap(i, NULL, NULL, &pp);
    char target[META_ADDR_MAX + 1], err[512];
    snprintf(target, sizeof target, "127.0.0.1:%d", pp);
    for (int hop = 0;; hop++) {
        int rc;
        uint8_t *reply = NULL;
        size_t len = 0;
        if (cluster_admin(target, secret, secret_len, op, req, rl, timeout_ms, &rc, &reply, &len, err, sizeof err) != 0)
            die(1, "admin op %d to %s: %s", op, target, err);
        if (rc == CLUSTER_ERR_NOTLEADER && follow && hop < 3 && len > 0 && len < sizeof target) {
            memcpy(target, reply, len);
            target[len] = 0;
            free(reply);
            usleep(300000);
            continue;
        }
        free(reply);
        return rc;
    }
}

/* ------------------------------------------------------------------ the cluster and what must hold after a heal */

#define SETTLE_MS 60000
/* classes runs: the keep caps' age (repl_retain_s) and the longest quiet tail that waits for a first switch */
#define CLASSES_RETAIN_S 30
#define CLASSES_TAIL_MS (cls_defer_s * 1000 + 60000)

/* Every node up and answering, one leader that every core node names, every member UP, the same metadata. A node
 * stuck in a state nobody leaves is what this is for. Returns 0, or -1 with `why` naming what is not yet so. */
static int settle_bad = -1; /* the node a failing settled_once named last (STATUS), for the dump at a timeout */

/* The threads of node i: name, state and kernel wait channel (what a cluster thread that answers no STATUS waits on) */
static void dump_threads(int i)
{
    pid_t pid;
    node_snap(i, &pid, NULL, NULL);
    if (pid <= 0)
        return;
    char d[64];
    snprintf(d, sizeof d, "/proc/%d/task", (int)pid);
    DIR *dir = opendir(d);
    if (!dir)
        return;
    fprintf(stderr, "jepsen-cluster: threads of node %d (pid %d): name state wchan\n", i, (int)pid);
    struct dirent *e;
    while ((e = readdir(dir))) {
        if (e->d_name[0] == '.')
            continue;
        char p[384], comm[64] = "?", st[512] = "", wch[128] = "?";
        FILE *f;
        snprintf(p, sizeof p, "%s/%s/comm", d, e->d_name);
        if ((f = fopen(p, "r"))) {
            if (fgets(comm, sizeof comm, f))
                comm[strcspn(comm, "\n")] = 0;
            fclose(f);
        }
        snprintf(p, sizeof p, "%s/%s/stat", d, e->d_name);
        if ((f = fopen(p, "r"))) {
            if (!fgets(st, sizeof st, f))
                st[0] = 0;
            fclose(f);
        }
        const char *rp = strrchr(st, ')');
        snprintf(p, sizeof p, "%s/%s/wchan", d, e->d_name);
        if ((f = fopen(p, "r"))) {
            if (!fgets(wch, sizeof wch, f))
                snprintf(wch, sizeof wch, "?");
            fclose(f);
        }
        fprintf(stderr, "  %s %s %c %s\n", e->d_name, comm, rp && rp[1] && rp[2] ? rp[2] : '?', wch);
    }
    closedir(dir);
    if (access("/usr/bin/gdb", X_OK) == 0) { /* the node is our child: ptrace is allowed under yama scope 1 */
        char cmd[160];
        snprintf(cmd, sizeof cmd, "timeout 60 gdb -p %d -batch -ex 'thread apply all bt' </dev/null >&2 2>&1",
                 (int)pid);
        fflush(stderr);
        if (system(cmd) != 0) {
        }
    }
}

static int settled_once(char *why, size_t wn)
{
    struct view v[MAXN];
    int have[MAXN] = {0}, leaders = 0, leader_i = -1, rc = 0;
    for (int i = 0; i < nn && !rc; i++) {
        if (nodes[i].dead_for_good)
            continue;
        pid_t pid;
        node_snap(i, &pid, NULL, NULL);
        if (pid <= 0 || nodes[i].paused) {
            snprintf(why, wn, "node %d is %s", i, pid <= 0 ? "not running" : "paused");
            rc = -1;
        } else if (view_get(i, &v[i], 2500) != 0) {
            snprintf(why, wn, "node %d does not answer STATUS: %s", i, view_err);
            settle_bad = i;
            rc = -1;
        } else {
            have[i] = 1;
            if (v[i].st.mode == CLUSTER_MODE_NONE) {
                snprintf(why, wn, "node %d is in no cluster", i);
                rc = -1;
            } else if (v[i].st.role == RAFT_LEADER_ROLE && v[i].st.mode == CLUSTER_MODE_CORE) {
                leaders++;
                leader_i = i;
            }
        }
    }
    if (!rc && leaders != 1) {
        snprintf(why, wn, "%d leaders", leaders);
        rc = -1;
    }
    if (!rc) {
        struct view *l = &v[leader_i];
        uint64_t h = meta_hash(&l->m);
        if (l->m.nmembers != (uint32_t)nn) {
            snprintf(why, wn, "the leader's metadata has %u members, not %d", (unsigned)l->m.nmembers, nn);
            rc = -1;
        }
        for (uint32_t k = 0; !rc && k < l->m.nmembers; k++) {
            int ni = idx_of_id(l->m.members[k].id);
            int expect_dead = ni >= 0 && nodes[ni].dead_for_good;
            uint8_t st = l->m.members[k].state;
            if (expect_dead) {
                if (st != META_OUT && st != META_DESTROYED) {
                    snprintf(why, wn, "permanently dead member %u is %s (expected OUT/DESTROYED)",
                             (unsigned)l->m.members[k].id, meta_member_state_name(st));
                    rc = -1;
                }
            } else if (st != META_UP) {
                snprintf(why, wn, "member %u is %s", (unsigned)l->m.members[k].id, meta_member_state_name(st));
                rc = -1;
            }
        }
        for (int i = 0; !rc && i < nn; i++) {
            if (nodes[i].dead_for_good)
                continue;
            if (v[i].st.mode == CLUSTER_MODE_CORE && v[i].st.leader != l->st.self) {
                snprintf(why, wn, "node %d names leader %u, not %u", i, (unsigned)v[i].st.leader, (unsigned)l->st.self);
                rc = -1;
            } else if (v[i].m.applied != l->m.applied || meta_hash(&v[i].m) != h) {
                snprintf(why, wn, "node %d has not caught up with the leader's metadata (applied %" PRIu64 ", leader %"
                         PRIu64 ")", i, (uint64_t)v[i].m.applied, (uint64_t)l->m.applied);
                rc = -1;
            }
        }
    }
    for (int i = 0; i < nn; i++)
        if (have[i])
            view_free(&v[i]);
    return rc;
}

static int64_t settle_ms_total, settle_ms_max;
static int settles;

static void settle(const char *after)
{
    char why[512] = "";
    int64_t t0 = now_ms();
    int good = 0;
    while (now_ms() - t0 < SETTLE_MS) {
        check_unexpected_exits();
        if (settled_once(why, sizeof why) == 0) {
            if (++good >= 2)
                break;
        } else
            good = 0;
        usleep(200000);
    }
    int64_t took = now_ms() - t0;
    if (good < 2) {
        if (settle_bad >= 0 && strstr(why, "does not answer STATUS"))
            dump_threads(settle_bad);
        die(1, "no settle within %d ms after %s: %s", SETTLE_MS, after, why);
    }
    ju_settled();
    settles++;
    settle_ms_total += took;
    if (took > settle_ms_max)
        settle_ms_max = took;
}

/* ---- the sampler: election safety, and the leaders and terms the run saw */

struct obs {
    uint64_t term;
    uint32_t self;
};
#define MAXOBS 200000
static struct obs *obs;
static _Atomic uint32_t nobs;
static _Atomic int sampler_run, last_leader = -1;
/* kvr (kv, classes): its replicas (3 for replicas=3, m + 1 for --ec K+M), the leader that rep_setup found, and
 * kv_leader: the node the record with the highest epoch names as its leader, as the sampler last saw it. */
static int rep_n = 3;
static int rep_leader = -1, rep_nodes[META_REPLICAS_MAX];
static uint32_t rep_number;
static _Atomic int kv_leader = -1;
static uint64_t kv_epoch;
static int rep_full_mask(void) { return (1 << rep_n) - 1; }

static void kv_leader_see(const struct view *v)
{
    if (rep_leader < 0)
        return;
    for (uint32_t k = 0; k < v->m.nvolumes; k++) {
        const struct meta_volume *mv = &v->m.volumes[k];
        if (mv->number != rep_number || !mv->leader || mv->epoch < kv_epoch)
            continue;
        for (int i = 0; i < nn; i++)
            if (atomic_load(&nodes[i].id) == mv->leader) {
                if (atomic_load(&kv_leader) != i || kv_epoch != mv->epoch)
                    ev("kvr: leader node %d at epoch %llu (was node %d)", i, (unsigned long long)mv->epoch,
                       atomic_load(&kv_leader));
                kv_epoch = mv->epoch;
                atomic_store(&kv_leader, i);
            }
    }
}
static pthread_t sampler_th;
static uint64_t samples_ok, samples_failed;

/* Sample VmHWM/VmRSS and open FDs for a process (for resource reporting on large runs). */
static unsigned proc_count_fds(pid_t pid)
{
    char p[64];
    snprintf(p, sizeof p, "/proc/%d/fd", (int)pid);
    DIR *d = opendir(p);
    if (!d)
        return 0;
    unsigned n = 0;
    for (struct dirent *e; (e = readdir(d));)
        if (e->d_name[0] != '.')
            n++;
    closedir(d);
    return n;
}

static uint64_t proc_rss_kb(pid_t pid)
{
    char p[64], ln[256];
    snprintf(p, sizeof p, "/proc/%d/status", (int)pid);
    FILE *f = fopen(p, "r");
    if (!f)
        return 0;
    uint64_t hwm = 0, rss = 0;
    while (fgets(ln, sizeof ln, f)) {
        unsigned long long v = 0;
        if (sscanf(ln, "VmHWM: %llu kB", &v) == 1)
            hwm = (uint64_t)v;
        else if (sscanf(ln, "VmRSS: %llu kB", &v) == 1)
            rss = (uint64_t)v;
    }
    fclose(f);
    return hwm > rss ? hwm : rss;
}

static int proc_status_rss_threads(pid_t pid, uint64_t *rss_kb_out, unsigned *threads_out)
{
    char p[64], ln[256];
    snprintf(p, sizeof p, "/proc/%d/status", (int)pid);
    FILE *f = fopen(p, "r");
    if (!f)
        return -1;
    uint64_t rss = 0;
    unsigned thr = 0;
    while (fgets(ln, sizeof ln, f)) {
        unsigned long long v = 0;
        if (sscanf(ln, "VmRSS: %llu kB", &v) == 1)
            rss = (uint64_t)v;
        else if (sscanf(ln, "Threads: %llu", &v) == 1)
            thr = (unsigned)v;
    }
    fclose(f);
    if (rss_kb_out)
        *rss_kb_out = rss;
    if (threads_out)
        *threads_out = thr;
    return 0;
}

static _Atomic unsigned harness_peak_fds;
static void proc_metrics_sample(void)
{
    unsigned hf = proc_count_fds(getpid());
    unsigned prev_hf = atomic_load(&harness_peak_fds);
    if (hf > prev_hf)
        atomic_store(&harness_peak_fds, hf);
    for (int i = 0; i < nn; i++) {
        pid_t pid;
        node_snap(i, &pid, NULL, NULL);
        if (pid <= 0)
            continue;
        uint64_t rss = proc_rss_kb(pid);
        if (rss > atomic_load(&nodes[i].peak_rss_kb))
            atomic_store(&nodes[i].peak_rss_kb, rss);
        unsigned nf = proc_count_fds(pid);
        if (nf > atomic_load(&nodes[i].peak_fds))
            atomic_store(&nodes[i].peak_fds, nf);
    }
}

static void *sampler(void *arg)
{
    (void)arg;
    int64_t last_res = 0;
    while (atomic_load(&sampler_run)) {
        if (now_ms() - last_res >= 1000) {
            proc_metrics_sample();
            last_res = now_ms();
        }
        for (int i = 0; i < nn && atomic_load(&sampler_run); i++) {
            if (nodes[i].dead_for_good)
                continue;
            pid_t pid;
            node_snap(i, &pid, NULL, NULL);
            if (pid <= 0 || node_paused(i))
                continue;
            struct view v;
            if (view_get(i, &v, 2000) != 0) {
                samples_failed++;
                continue;
            }
            samples_ok++;
            kv_leader_see(&v);
            if (v.st.role == RAFT_LEADER_ROLE && v.st.mode == CLUSTER_MODE_CORE) {
                for (uint32_t hi = 0; hi < v.st.nheard; hi++) {
                    const struct cluster_heard *h = &v.st.heard[hi];
                    for (uint32_t vi = 0; vi < h->nvols; vi++)
                        if (h->vols[vi].v.health == CL_HEALTH_LOCAL_FAULT) {
                            if (h->vols[vi].v.fault_reason == CL_FAULT_REFUSED && h->id == atomic_load(&rebuild_excuse_node) &&
                                h->vols[vi].v.volume == atomic_load(&rebuild_excuse_vol) &&
                                now_ms() < atomic_load(&rebuild_excuse_until_ms)) {
                                atomic_fetch_add(&rebuild_excused, 1);
                                continue;
                            }
                            if (atomic_fetch_add(&r9_local_faults, 1) == 0)
                                snprintf(r9_local_fault_msg, sizeof r9_local_fault_msg,
                                         "member %u volume %u reported LOCAL_FAULT (%s)", (unsigned)h->id,
                                         (unsigned)h->vols[vi].v.volume,
                                         cluster_fault_reason_name(h->vols[vi].v.fault_reason));
                        }
                }
                atomic_store(&last_leader, i);
                uint32_t k = atomic_load(&nobs);
                if (k == 0 || obs[k - 1].term != v.st.term || obs[k - 1].self != v.st.self) {
                    if (k < MAXOBS) {
                        obs[k] = (struct obs){v.st.term, v.st.self};
                        atomic_store(&nobs, k + 1);
                    }
                }
            }
            view_free(&v);
        }
        usleep(150000);
    }
    return NULL;
}

/* a term has at most one leader (O(n) hash table so 72h runs never run O(n^2) at shutdown) */
static int check_election_safety(unsigned *terms, unsigned *leader_changes)
{
    int bad = 0;
    uint32_t n = atomic_load(&nobs);
    *terms = *leader_changes = 0;
    if (n > 0) {
        size_t cap = 16;
        while (cap < (size_t)n * 2 + 8)
            cap *= 2;
        struct term_slot {
            uint64_t term;
            uint32_t self;
            uint8_t used;
        } *ht = calloc(cap, sizeof *ht);
        if (!ht)
            die(2, "out of memory");
        size_t mask = cap - 1;
        for (uint32_t a = 0; a < n; a++) {
            size_t idx = (size_t)(mix(obs[a].term) & mask);
            while (ht[idx].used && ht[idx].term != obs[a].term)
                idx = (idx + 1) & mask;
            if (!ht[idx].used) {
                ht[idx].used = 1;
                ht[idx].term = obs[a].term;
                ht[idx].self = obs[a].self;
                (*terms)++;
            } else if (ht[idx].self != obs[a].self) {
                fprintf(stderr, "jepsen-cluster: two leaders in term %" PRIu64 ": members %u and %u\n", obs[a].term,
                        (unsigned)ht[idx].self, (unsigned)obs[a].self);
                bad++;
            }
        }
        free(ht);
    }
    uint32_t last = 0;
    for (uint32_t a = 0; a < n; a++)
        if (obs[a].self != last) {
            (*leader_changes)++;
            last = obs[a].self;
        }
    return bad;
}

/* ------------------------------------------------------------------ clients */

static _Atomic unsigned refused_foreign, client_connects;

static int connect_node(int i, int true_port, tsdbc **c)
{
    if (strcmp(nodes[i].role, "storage") == 0)
        return -1; /* storage-only nodes serve internal cluster traffic only (no client gateway) */
    pid_t pid;
    int cport;
    pthread_mutex_lock(&tbl_mu);
    pid = nodes[i].pid;
    cport = !true_port && nodes[i].cport_stale ? nodes[i].cport_stale : nodes[i].cport;
    pthread_mutex_unlock(&tbl_mu);
    if (pid <= 0 || cport <= 0)
        return -1;
    tsdbc_options o = {.connect_ms = 1000};
    if (want_auth) { /* the workloads' clients log in as the superuser of the init (cluster_users.h) */
        o.user = "jroot";
        o.password = "jroot-pw";
        o.require_auth = 1;
    }
    if (tsdbc_connect_opts("127.0.0.1", cport, &o, c) != 0)
        return -1;
    if (strcmp(mutant, "takeover") != 0 && !th_owns_port(pid, cport)) { /* "takeover" is the planted client that skips it */
        tsdbc_close(*c);
        *c = NULL;
        atomic_fetch_add(&refused_foreign, 1);
        return -1;
    }
    tsdbc_set_retry(*c, 0); /* the history records what the node answered */
    tsdbc_set_timeout(*c, 3000);
    atomic_fetch_add(&client_connects, 1);
    return 0;
}

#include "cluster_users.h"

/* ------------------------------------------------------------------ the histories and their checker */

enum { WS_INDET = 0, WS_OK = 1, WS_FAIL = 2 };
struct wr {
    int8_t nk, keys[3];
    uint8_t st;
    uint8_t is_del;
    int8_t node; /* the node it was sent to */
    int64_t begin, end; /* end: INT64_MAX while indeterminate */
};
struct rd {
    int64_t begin, end;
    int8_t node; /* the node that answered (kv_roam: a stale read names it) */
    uint32_t seen[KEYS]; /* the id of the write whose value a key shows, 0: nothing */
    uint8_t stray;
    uint32_t own; /* kv-via, session 1: the id of the client's own write, acknowledged on this connection just before */
};
#define MAXSESS 4
struct hist {
    char name[48];
    pthread_mutex_t mu;
    struct wr *w;
    uint32_t nw, wcap;
    struct rd *r[MAXSESS];
    uint32_t nr[MAXSESS], rcap[MAXSESS];
    uint32_t final[KEYS];
    int have_final;
    uint64_t reads_failed;
};
static struct hist hists[MAXN];
#define MAX_WRITE_ID (8u << 20) /* a float32 holds integers exactly up to 2^24 */

static uint32_t hist_begin_op(struct hist *h, const int *keys, int nk, int node, uint8_t is_del)
{
    pthread_mutex_lock(&h->mu);
    if (h->nw == h->wcap) {
        h->wcap = h->wcap ? h->wcap * 2 : 4096;
        h->w = realloc(h->w, h->wcap * sizeof *h->w);
        if (!h->w)
            die(2, "out of memory");
    }
    struct wr *w = &h->w[h->nw++];
    memset(w, 0, sizeof *w);
    w->nk = (int8_t)nk;
    w->node = (int8_t)node;
    w->is_del = is_del;
    for (int k = 0; k < nk; k++)
        w->keys[k] = (int8_t)keys[k];
    w->st = WS_INDET;
    w->begin = now_ns();
    w->end = INT64_MAX;
    uint32_t id = h->nw;
    pthread_mutex_unlock(&h->mu);
    return id;
}
static void hist_end(struct hist *h, uint32_t id, int st)
{
    pthread_mutex_lock(&h->mu);
    h->w[id - 1].st = (uint8_t)st;
    if (st != WS_INDET)
        h->w[id - 1].end = now_ns();
    pthread_mutex_unlock(&h->mu);
}
static struct rd *hist_read_slot(struct hist *h, int sess)
{
    if (h->nr[sess] == h->rcap[sess]) {
        h->rcap[sess] = h->rcap[sess] ? h->rcap[sess] * 2 : 4096;
        h->r[sess] = realloc(h->r[sess], h->rcap[sess] * sizeof *h->r[sess]);
        if (!h->r[sess])
            die(2, "out of memory");
    }
    struct rd *r = &h->r[sess][h->nr[sess]++];
    memset(r, 0, sizeof *r);
    return r;
}

/* The one place that says where kv-local's series live: node i's series is in a cluster volume of one replica that the
 * group placed on node i (kv_vol[i], made by kv_setup, which also creates the series there; a node's root takes no
 * series). The workload looks it up by name: a node that has not opened its volume yet (a restart waits for the group
 * to record the open) says NOTFOUND or UNAVAILABLE, and the client tries again. */
static char kv_vol[MAXN][META_NAME_MAX];
static int nhists;            /* histories in use: kv-local one per node, kv and classes REP_HISTS */
static int hist_node[MAXN];   /* the node a history's clients talk to */
/* kv and classes (kv_roam): a client connects to a random member, not to kvr's leader, and now and then drops its
 * connection to start again elsewhere; a replica or a member without kvr answers MOVED (route_decide in tsdbd, D5:
 * reads too), which the history counts as definitely failed, and the client follows it to the node it names (by
 * node id, through the node table: never to the address in the body). Each history logs its first moves and the node
 * it talks to after each; kv_moved counts them all. The ids were made on the leader (hist_sid): a member without kvr
 * knows no name of it. */
static int kv_roam;
static tsdb_sid hist_sid[MAXN];
static _Atomic uint64_t kv_moved;
static int kv_resolve(tsdbc *c, int hi, tsdb_sid *sid)
{
    if (kv_roam && hist_sid[hi]) {
        *sid = hist_sid[hi];
        return 0;
    }
    return tsdbc_series(c, hists[hi].name, 0, sid);
}

/* the node a history's client connects to without kv_roam: kvr's current leader (kv, classes), kv-local's fixed node */
static int hist_target(int hi)
{
    int l = atomic_load(&kv_leader);
    return want_rep && l >= 0 ? l : hist_node[hi];
}

/* the node a (re)connecting client of history hi takes: hist_target(hi), or under kv_roam the one a MOVED named, else
 * a random member */
static int kv_pick(int hi, int *next, uint64_t *r)
{
    if (!kv_roam)
        return hist_target(hi);
    if (*next >= 0 && strcmp(nodes[*next].role, "storage") != 0) {
        int n = *next;
        *next = -1;
        return n;
    }
    *next = -1;
    int gw[MAXN], ngw = 0;
    for (int i = 0; i < nn; i++)
        if (strcmp(nodes[i].role, "storage") != 0)
            gw[ngw++] = i;
    return ngw > 0 ? gw[mix(*r += 1) % (uint64_t)ngw] : (int)(mix(*r += 1) % (uint64_t)nn);
}

/* after a failed request on node `from`: a MOVED sets *next to the node it names; 1 when it was a MOVED */
static int kv_follow(tsdbc *c, int hi, int from, int *next, unsigned *logged, const char *who)
{
    tsdbc_err_info e;
    if (!kv_roam || tsdbc_last_error(c, &e) != TSDB_ERR_MOVED || !e.nmoved)
        return 0;
    int to = idx_of_id(e.moved[0].node_id);
    uint64_t n = atomic_fetch_add(&kv_moved, 1) + 1;
    *next = to;
    if (++*logged <= 5 || n % 1000 == 0)
        printf("jepsen-cluster: %s of %s: MOVED by node %d to node %d (id %u, epoch %u); it talks to node %d now "
               "(%" PRIu64 " moves)\n", who, hists[hi].name, from, to, (unsigned)e.moved[0].node_id,
               (unsigned)e.moved[0].epoch, to, n);
    return 1;
}

static int64_t key_ts(int k) { return KV_BASE_TS + (int64_t)k * 1000; }
static int ts_key(int64_t ts)
{
    int64_t d = ts - KV_BASE_TS;
    return d >= 0 && d % 1000 == 0 && d / 1000 < KEYS ? (int)(d / 1000) : -1;
}

static _Atomic int kv_run;
static _Atomic uint64_t kv_ok, kv_fail, kv_indet;
static pthread_t kv_threads[2 * MAXN + 1];
static int nkv_threads;

/* kv-via: every client sits on a random member, so most operations are forwarded to kvr's leader by the member they
 * reached (the entry node: s2f's FORWARD). via_entry[h][0] is the node the writer of history h is connected to for
 * its next request, [1] the reader's, -1 while it has none: the nemeses aim at those nodes (via_pick, nem_fwdstall).
 * via_fwd counts the operations that were answered through an entry node while kvr's leader did not change under
 * them: a run that forwarded nothing proves nothing about forwarding, so it fails. */
static _Atomic int via_entry[MAXN][2];
static _Atomic uint64_t via_fwd, via_fwd_reads, via_ryw_reads;
static _Atomic uint64_t via_picks, via_aimed; /* pick_node's picks, and those aimed at an entry node (review F8) */
static _Atomic int via_steer = -1; /* a node the writers go to now (nem_fwdstall), -1: any, as kv_roam says */
static void via_set(int hi, int role, int node)
{
    if (want_via)
        atomic_store(&via_entry[hi][role], node);
}
static void via_note(int node, int leader_before, _Atomic uint64_t *ctr)
{
    if (want_via && node != leader_before && leader_before >= 0 && leader_before == atomic_load(&kv_leader))
        atomic_fetch_add(ctr, 1);
}
/* a node some client is connected to (a writer only, with `writers`) that does not lead kvr, -1 when there is none */
static int via_pick(int writers)
{
    int cand[2 * MAXN], n = 0, l = atomic_load(&kv_leader);
    for (int hi = 0; hi < nhists; hi++)
        for (int role = 0; role < (writers ? 1 : 2); role++) {
            int x = atomic_load(&via_entry[hi][role]);
            if (x >= 0 && x != l)
                cand[n++] = x;
        }
    return n ? cand[rnd() % (uint64_t)n] : -1;
}

static int kv_read_all(tsdbc *c, tsdb_sid sid, struct rd *rd);
static void *kv_writer(void *arg)
{
    int hi = (int)(intptr_t)arg, node = hist_node[hi], next = -1;
    unsigned logged = 0;
    struct hist *h = &hists[hi];
    tsdbc *c = NULL;
    tsdb_sid sid = 0;
    uint64_t r = mix(seed * 31 + (uint64_t)hi);
    while (atomic_load(&kv_run)) {
        if (c && want_via && atomic_load(&via_steer) >= 0 && atomic_load(&via_steer) != node) { /* steered elsewhere */
            tsdbc_close(c);
            c = NULL;
        }
        if (!c) {
            via_set(hi, 0, -1);
            node = kv_pick(hi, &next, &r);
            if (want_via && atomic_load(&via_steer) >= 0)
                node = atomic_load(&via_steer);
            if (connect_node(node, 0, &c) != 0 || kv_resolve(c, hi, &sid) != 0) {
                if (c)
                    tsdbc_close(c);
                c = NULL;
                usleep(30000);
                continue;
            }
        }
        via_set(hi, 0, node);
        if (h->nw >= MAX_WRITE_ID)
            break;
        int nk = 1 + (int)(mix(r += 1) % 3), keys[3];
        for (int k = 0; k < nk;) {
            int cand = (int)(mix(r += 1) % KEYS), dup = 0;
            for (int j = 0; j < k; j++)
                dup |= keys[j] == cand;
            if (!dup)
                keys[k++] = cand;
        }
        for (int a = 0; a < nk; a++) /* ascending timestamps */
            for (int b = a + 1; b < nk; b++)
                if (keys[b] < keys[a]) {
                    int t = keys[a];
                    keys[a] = keys[b];
                    keys[b] = t;
                }
        int do_del = (nemeses & N_BACKUP) && h->nw >= 10 && nk == 1 && mix(r += 1) % 7 == 0;
        uint32_t id = hist_begin_op(h, keys, nk, node, (uint8_t)do_del);
        int64_t ts[3];
        float val[3];
        for (int k = 0; k < nk; k++) {
            ts[k] = key_ts(keys[k]);
            val[k] = (float)id;
        }
        int lead0 = atomic_load(&kv_leader);
        int rc;
        if (do_del) {
            rc = tsdbc_delete_range(c, sid, ts[0], ts[0] + 1);
        } else if ((want_ec_k || r10_convert_on) && nk == 1 && mix(r += 1) % 3 == 0) {
            /* --ec: a replace of the key's one row (a tombstone of [ts, ts + 1) and the row in one commit): into a settled
             * key it is a young part with a tombstone above the object (design-cluster-data.md E6, the read path of R8 that
             * is the easiest to get wrong); as a write of one key it fits the model of an insert */
            tsdb_values tv = {TSDB_FLOAT32, val, NULL};
            rc = tsdbc_replace_range(c, sid, ts[0], ts[0] + 1, ts, &tv, 1);
            atomic_fetch_add(&ec_replaces, 1);
        } else
            rc = tsdbc_insert_series(c, sid, ts, val, (size_t)nk);
        if (rc == 0) {
            hist_end(h, id, WS_OK);
            atomic_fetch_add(&kv_ok, 1);
            via_note(node, lead0, &via_fwd);
            /* kv-via, read-your-writes: now and then the client reads the series back on the connection that was
             * acknowledged, as the one that wrote (session 1: the reader thread owns session 0). Whatever member
             * answers, it must show this write or a newer one at every key the write set. */
            if (want_via && !do_del && mix(r += 1) % 2 == 0) {
                struct rd tmp;
                memset(&tmp, 0, sizeof tmp);
                tmp.node = (int8_t)node;
                tmp.own = id;
                if (kv_read_all(c, sid, &tmp) == 0) {
                    *hist_read_slot(h, 1) = tmp;
                    atomic_fetch_add(&via_ryw_reads, 1);
                } else {
                    tsdbc_close(c);
                    c = NULL;
                }
            }
        } else if (rc == TSDB_ERR_UNAVAILABLE || rc == TSDB_ERR_MOVED || rc == TSDB_ERR_INVALID ||
                   rc == TSDB_ERR_DROPPED || rc == TSDB_ERR_NOTFOUND || rc == TSDB_ERR_DENIED) {
            if (rc == TSDB_ERR_UNAVAILABLE) {
                tsdb_unavail u[4];
                unsigned nu = 0;
                if (tsdbc_unavailable(c, u, 4, &nu) == 0)
                    for (unsigned ui = 0; ui < nu; ui++)
                        if (u[ui].reason == TSDB_WHY_FULL) {
                            atomic_fetch_add(&kv_why_full, 1);
                            break;
                        }
            }
            hist_end(h, id, WS_FAIL); /* refused: definitely not applied */
            atomic_fetch_add(&kv_fail, 1);
            if (kv_follow(c, hi, node, &next, &logged, "the writer") || rc == TSDB_ERR_MOVED ||
                rc == TSDB_ERR_UNAVAILABLE) { /* kvr may lead elsewhere now */
                tsdbc_close(c);
                c = NULL;
            }
        } else {
            hist_end(h, id, WS_INDET); /* the node may have applied it */
            atomic_fetch_add(&kv_indet, 1);
            tsdbc_close(c);
            c = NULL;
        }
        if (c && kv_roam && mix(r += 1) % 200 == 0) { /* start again on a random member */
            tsdbc_close(c);
            c = NULL;
        }
        usleep((useconds_t)(1000 + mix(r += 1) % 3000));
    }
    if (c)
        tsdbc_close(c);
    return NULL;
}

/* One read of the whole series into `rd`. 0, or the client's error. */
static int kv_read_all(tsdbc *c, tsdb_sid sid, struct rd *rd)
{
    tsdb_points p;
    rd->begin = now_ns();
    int rc = tsdbc_query_points(c, sid, INT64_MIN, INT64_MAX, &p);
    rd->end = now_ns();
    if (rc != 0)
        return rc;
    for (size_t i = 0; i < p.n; i++) {
        int k = ts_key(p.ts[i]);
        if (k < 0 || isnan(p.values[i]))
            rd->stray |= k < 0;
        else
            rd->seen[k] = (uint32_t)p.values[i];
    }
    free(p.ts);
    free(p.values);
    return 0;
}

static void *kv_reader(void *arg)
{
    int hi = (int)(intptr_t)arg, node = hist_node[hi], next = -1;
    unsigned logged = 0;
    uint64_t r = mix(seed * 37 + (uint64_t)hi);
    struct hist *h = &hists[hi];
    tsdbc *c = NULL;
    tsdb_sid sid = 0;
    while (atomic_load(&kv_run)) {
        if (!c) {
            via_set(hi, 1, -1);
            node = kv_pick(hi, &next, &r);
            if (connect_node(node, 0, &c) != 0 || kv_resolve(c, hi, &sid) != 0) {
                if (c)
                    tsdbc_close(c);
                c = NULL;
                usleep(30000);
                continue;
            }
        }
        struct rd tmp;
        memset(&tmp, 0, sizeof tmp);
        tmp.node = (int8_t)node;
        via_set(hi, 1, node);
        int lead0 = atomic_load(&kv_leader);
        if (kv_read_all(c, sid, &tmp) == 0) {
            *hist_read_slot(h, 0) = tmp;
            via_note(node, lead0, &via_fwd_reads);
        } else {
            if (!kv_follow(c, hi, node, &next, &logged, "the reader")) /* MOVED: not applied, not a failure */
                h->reads_failed++;
            tsdbc_close(c);
            c = NULL;
        }
        if (c && kv_roam && mix(r += 1) % 200 == 0) {
            tsdbc_close(c);
            c = NULL;
        }
        usleep(8000);
    }
    if (c)
        tsdbc_close(c);
    return NULL;
}

/* Before the first fault: one cluster volume of one replica per node (the group places a new volume on the node that
 * leads the fewest, so nn volumes land one on each node), then every node's series in the volume it holds, created
 * through that node (TSDB_CLUSTER_WRITES=1 lets the leader of a volume take writes). */
static void kv_setup(void)
{
    for (int i = 0; i < nn; i++) {
        char vn[16];
        uint8_t req[META_NAME_MAX + 8];
        snprintf(vn, sizeof vn, "kvl%d", i);
        size_t rl = cluster_volume_add_encode(vn, 1, req);
        int rc = admin_real(0, CLUSTER_OP_VOLUME_ADD, req, rl, 1, 15000);
        if (rc != 0)
            die(1, "volume add %s: %s", vn, cluster_strerror(rc));
    }
    int64_t t0 = now_ms();
    for (int placed = 0; !placed;) {
        struct view v;
        if (view_get(0, &v, 2000) == 0) {
            placed = 1;
            for (int i = 0; i < nn && placed; i++) {
                uint32_t id = atomic_load(&nodes[i].id);
                kv_vol[i][0] = 0;
                for (uint32_t k = 0; k < v.m.nvolumes; k++) {
                    const struct meta_volume *mv = &v.m.volumes[k];
                    if (!strncmp(mv->name, "kvl", 3) && mv->nrep == 1 && mv->rep[0].node == id && mv->rep[0].open_gen >= 1)
                        snprintf(kv_vol[i], sizeof kv_vol[i], "%s", mv->name);
                }
                placed = kv_vol[i][0] != 0;
            }
            view_free(&v);
        }
        if (!placed && now_ms() - t0 > 60000)
            die(1, "kv-local: the volumes kvl0..kvl%d were not placed one on each node and opened", nn - 1);
        if (!placed)
            usleep(200000);
    }
    nhists = nn;
    for (int i = 0; i < nn; i++) {
        snprintf(hists[i].name, sizeof hists[i].name, "kvl.n%d", i);
        hist_node[i] = i;
        pthread_mutex_init(&hists[i].mu, NULL);
        /* the group has recorded the open; the node opens its volume once it applied that too */
        for (int64_t t1 = now_ms();; usleep(100000)) {
            tsdbc *c = NULL;
            tsdb_sid sid = 0;
            int rc = connect_node(i, 1, &c);
            if (rc == 0)
                rc = tsdbc_series_create_ex(c, hists[i].name, TSDB_FLOAT32, kv_vol[i], TSDB_SERIES_UNIQUE_TS, &sid);
            if (c)
                tsdbc_close(c);
            if (rc == 0 && TSDB_SID_VOLUME(sid) == 0)
                die(1, "node %d: series %s went to the root, not to volume %s", i, hists[i].name, kv_vol[i]);
            if (rc == 0)
                break;
            if ((rc != TSDB_ERR_UNAVAILABLE && rc != TSDB_ERR_NOTFOUND) || now_ms() - t1 > 30000)
                die(1, "node %d: cannot create the series of kv-local in volume %s: %s", i, kv_vol[i],
                    tsdbc_strerror(rc));
        }
    }
}

/* kv and classes: one cluster volume "kvr" of 3 replicas with the replication driver (no TSDB_CLUSTER_WRITES), REP_HISTS
 * series with a writer and a reader each and the filler's series, all created and written through the volume's leader
 * (the replicas answer UNAVAILABLE). The leader is never killed, powered off, paused or armed at a restart (pick_node):
 * a restarted leader never leads its epoch again and nothing fails the volume over before r3e-failover; the one fault
 * it takes is the terminal crash point (nem_terminal). */
#define REP_HISTS 2
#define FILL_BASE (KV_BASE_TS + 86400000LL) /* the filler's rows: a day after the keys, never a key */
static char rep_dir[META_REPLICAS_MAX][PATH_MAX + 32];
static _Atomic uint64_t fill_ok, fill_err;
/* The filler's batches in the order sent (one thread; read after kv_stop joined it): the timestamps [ts0, ts1] of each,
 * its row count and its outcome (WS_*). Batches never overlap (the frontier only moves ahead, also past a failed one),
 * so every row of kvr.fill belongs to exactly one. */
struct fbatch {
    int64_t ts0, ts1, begin, end;
    int n, st;
};
static struct fbatch *fb;
static size_t nfb, cfb;

static int rep_leader_refresh(void);
static void rep_setup_move(void);
static int admin_any(int op, const void *req, size_t rl, int timeout_ms);

static void rep_setup(void)
{
    uint8_t req[META_NAME_MAX + 8];
    size_t rl = cluster_volume_add_encode("kvr", (uint32_t)rep_n, req);
    int rc = want_ec_k ? 0 : admin_real(0, CLUSTER_OP_VOLUME_ADD, req, rl, 1, 15000);
    if (rc != 0)
        die(1, "volume add kvr: %s", cluster_strerror(rc));
    if (want_ec_k)
        ec_add_kvr();
    for (int64_t t0 = now_ms(); rep_leader < 0; usleep(200000)) {
        struct view v;
        if (now_ms() - t0 > 60000)
            die(1, "kv: the volume kvr was not opened on %d replicas with a leader within 60 s", rep_n);
        if (view_get(0, &v, 2000) != 0)
            continue;
        for (uint32_t k = 0; k < v.m.nvolumes; k++) {
            const struct meta_volume *mv = &v.m.volumes[k];
            if (strcmp(mv->name, "kvr") || mv->nrep != (uint32_t)rep_n || !mv->leader)
                continue;
            int ok = 1, lead = -1;
            for (int r = 0; r < rep_n; r++) {
                rep_nodes[r] = -1;
                for (int i = 0; i < nn; i++)
                    if (atomic_load(&nodes[i].id) == mv->rep[r].node)
                        rep_nodes[r] = i;
                ok &= rep_nodes[r] >= 0 && mv->rep[r].open_gen >= 1;
                if (rep_nodes[r] >= 0 && mv->rep[r].node == mv->leader)
                    lead = rep_nodes[r];
            }
            if (ok && lead >= 0) {
                rep_number = mv->number;
                rep_leader = lead;
                kv_epoch = mv->epoch;
                atomic_store(&kv_leader, lead);
            }
        }
        view_free(&v);
    }
    for (int r = 0; r < rep_n; r++)
        node_vol_dir(rep_nodes[r], rep_number, rep_dir[r], sizeof rep_dir[r]);
    nhists = REP_HISTS;
    static const char *const names[REP_HISTS + 1] = {"kvr.a", "kvr.b", "kvr.fill"};
    for (int i = 0; i <= REP_HISTS; i++) {
        if (i < REP_HISTS) {
            snprintf(hists[i].name, sizeof hists[i].name, "%s", names[i]);
            hist_node[i] = rep_leader;
            pthread_mutex_init(&hists[i].mu, NULL);
        }
        /* The leader promotes itself once its EPOCH marker commits. Before the workload starts a member that has not yet
         * heard the leader (a slow start of many nodes) may report it unreachable and the group moves the leadership
         * (PLANNED): MOVED, or no answer from the old leader, then re-reads the record and goes to the new leader, within
         * the same bound. A setup that cannot create its series in 30 s is a harness failure (2), not a wrong answer;
         * so is one whose leader changes again and again (its peer links never came up), after 3 minutes in all: with
         * the 30 s alone, which every new leader gets, such a run sat here for hours and said nothing. */
        int64_t t0 = now_ms();
        int nlead = 0;
        for (int64_t t1 = t0;; usleep(100000)) {
            tsdbc *c = NULL;
            tsdb_sid sid = 0;
            rc = connect_node(rep_leader, 1, &c);
            if (rc == 0)
                rc = tsdbc_series_create_ex(c, names[i], TSDB_FLOAT32, "kvr", TSDB_SERIES_UNIQUE_TS, &sid);
            if (c)
                tsdbc_close(c);
            if (rc == 0) {
                if (i < REP_HISTS)
                    hist_sid[i] = sid;
                break;
            }
            if ((rc != TSDB_ERR_UNAVAILABLE && rc != TSDB_ERR_NOTFOUND && rc != TSDB_ERR_MOVED) ||
                now_ms() - t1 > 30000 || now_ms() - t0 > 180000)
                die(2, "kv setup: cannot create %s in kvr on its leader (node %d, %d leader changes in %lld s): %s",
                    names[i], rep_leader, nlead, (long long)(now_ms() - t0) / 1000, tsdbc_strerror(rc));
            if (rep_leader_refresh()) {
                t1 = now_ms(); /* a new leader: its own 30 s for its promotion */
                nlead++;
            }
        }
        if (i == 0)
            rep_setup_move();
    }
    for (int i = 0; i < REP_HISTS; i++)
        hist_node[i] = rep_leader; /* the leader may have moved since the first series */
    (void)rep_leader_refresh();
    kv_roam = 1;
    printf("jepsen-cluster: kvr is volume %" PRIu32 " on nodes", rep_number);
    for (int r = 0; r < rep_n; r++)
        printf("%s %d", r ? "," : "", rep_nodes[r]);
    printf("; its leader is node %d; clients on random members, moved to it\n", rep_leader);
}

/* kvr's ISR as the metadata group holds it: a mask of the replicas (bit r: rep_nodes[r]) in the record with the highest
 * ISR version among the copies of every running node (one node's copy may lag), its version in *ver. -1 when no node
 * answered. The leader commits on the union of the ISR in force and one it asked for (src/repl.c), and a member joins
 * only once its log reaches the commit point, so every member of the last ISR holds every write the leader
 * acknowledged; a replica outside it was not needed for the acknowledgements since it left. */
/* The largest CLASSES on kvr's replicas, -1 when none has one: 24-byte records, the filler's first class and then one
 * per switch, so 48 or more is a switch. */
static long long classes_most(void)
{
    long long most = -1;
    for (int r = 0; r < rep_n; r++) {
        struct stat cs;
        char cl[PATH_MAX + 64];
        snprintf(cl, sizeof cl, "%.4096s/CLASSES", rep_dir[r]);
        if (stat(cl, &cs) == 0 && (long long)cs.st_size > most)
            most = (long long)cs.st_size;
    }
    return most;
}

/* kvr's replica set as the metadata group holds it (R4: it changes under churn and a reset): the record of the copy
 * with the highest (set_version, epoch, applied) among the running nodes' copies. node[k] is the index of rep[k]'s
 * node in the table (-1: not in it), learner[k] its learner flag, isr_has[k] whether it is in the ISR. 0, or -1 when
 * no node answered or the volume is not in the copy. */
struct rrec {
    int nrep, node[META_REPLICAS_MAX], learner[META_REPLICAS_MAX], isr_has[META_REPLICAS_MAX], leader;
    int moving; /* a learner with `replaces` is in the set: a move is in flight */
    uint64_t set_version, epoch, rid[META_REPLICAS_MAX], open_gen[META_REPLICAS_MAX];
    uint32_t id[META_REPLICAS_MAX];
};

static int node_by_id(uint32_t id)
{
    for (int i = 0; i < nn; i++)
        if (id && atomic_load(&nodes[i].id) == id)
            return i;
    return -1;
}

static int rep_rec_get(struct rrec *o)
{
    memset(o, 0, sizeof *o);
    o->leader = -1;
    int have = 0;
    uint64_t best_applied = 0;
    for (int i = 0; i < nn; i++) {
        pid_t pid;
        node_snap(i, &pid, NULL, NULL);
        struct view v;
        if (pid <= 0 || node_paused(i) || view_get(i, &v, 2000) != 0)
            continue;
        for (uint32_t k = 0; k < v.m.nvolumes; k++) {
            const struct meta_volume *mv = &v.m.volumes[k];
            if (mv->number != rep_number)
                continue;
            if (have && (mv->set_version < o->set_version ||
                         (mv->set_version == o->set_version &&
                          (mv->epoch < o->epoch || (mv->epoch == o->epoch && v.m.applied <= best_applied)))))
                continue;
            have = 1;
            best_applied = v.m.applied;
            memset(o, 0, sizeof *o);
            o->set_version = mv->set_version;
            o->epoch = mv->epoch;
            o->nrep = (int)mv->nrep;
            o->leader = node_by_id(mv->leader);
            for (int r = 0; r < o->nrep && r < META_REPLICAS_MAX; r++) {
                o->id[r] = mv->rep[r].node;
                o->node[r] = node_by_id(mv->rep[r].node);
                o->learner[r] = mv->rep[r].learner;
                o->rid[r] = mv->rep[r].rid;
                o->open_gen[r] = mv->rep[r].open_gen;
                o->moving |= mv->rep[r].learner && mv->rep[r].replaces;
                for (uint32_t j = 0; j < mv->nisr; j++)
                    o->isr_has[r] |= mv->isr[j] == mv->rep[r].node;
            }
        }
        view_free(&v);
    }
    return have ? 0 : -1;
}

/* rep_setup: kvr's leader as the highest record among the running nodes' copies names it. 1 when it is another node
 * than rep_leader (rep_leader, kv_epoch and kv_leader follow it; epochs only grow). */
static int rep_leader_refresh(void)
{
    struct rrec r;
    if (rep_rec_get(&r) != 0 || r.leader < 0 || r.epoch < kv_epoch || r.leader == rep_leader)
        return 0;
    ev("kv setup: kvr's leader moved from node %d to node %d (epoch %llu)", rep_leader, r.leader,
       (unsigned long long)r.epoch);
    rep_leader = r.leader;
    kv_epoch = r.epoch;
    atomic_store(&kv_leader, r.leader);
    return 1;
}

/* JEPSEN_SETUP_MOVE=1 (the test of rep_setup's way round a leader change): a planned transfer of kvr to an ISR member
 * right after the first series was created, so that the next one meets MOVED. */
static void rep_setup_move(void)
{
    const char *e = getenv("JEPSEN_SETUP_MOVE");
    if (!e || atoi(e) <= 0)
        return;
    struct rrec r;
    for (int64_t t0 = now_ms(); rep_rec_get(&r) != 0 || r.leader < 0; usleep(200000))
        if (now_ms() - t0 > 30000)
            die(2, "JEPSEN_SETUP_MOVE: no record of kvr");
    for (int k = 0; k < r.nrep; k++)
        if (r.isr_has[k] && !r.learner[k] && r.node[k] >= 0 && r.node[k] != r.leader) {
            uint8_t body[16];
            size_t bl = cluster_volume_force_encode(rep_number, r.id[k], body);
            int rc = admin_any(CLUSTER_OP_VOLUME_TRANSFER, body, bl, 20000);
            ev("setup: transfer of kvr to node %d: %s", r.node[k], cluster_strerror(rc));
            printf("jepsen-cluster: setup: transfer of kvr from node %d to node %d: %s\n", r.leader, r.node[k],
                   cluster_strerror(rc));
            struct rrec r2;
            for (int64_t t0 = now_ms(); rc == 0 && now_ms() - t0 < 30000; usleep(100000))
                if (rep_rec_get(&r2) == 0 && r2.leader == r.node[k]) /* the record names it: the old one answers MOVED */
                    return;
            return;
        }
    die(2, "JEPSEN_SETUP_MOVE: no ISR member to take kvr");
}

/* After churn kvr's replicas are the record's: the end check compares those (control thread only, as every user of
 * rep_nodes and rep_dir). Only a settled record counts (3 replicas, no learner, all of them in the table). */
static int rep_sync_members(void)
{
    struct rrec r;
    if (rep_rec_get(&r) != 0 || r.nrep != rep_n)
        return 0;
    for (int k = 0; k < rep_n; k++)
        if (r.learner[k] || r.node[k] < 0)
            return 0;
    for (int k = 0; k < rep_n; k++) {
        rep_nodes[k] = r.node[k];
        node_vol_dir(r.node[k], rep_number, rep_dir[k], sizeof rep_dir[k]);
    }
    return 1;
}
static int r4_end_bad; /* the failures of the end checks of R4 (rep_final_check, r4_leftovers_check) */
static int r4_dynamic; /* churn: the replica set changes, rep_isr_mask follows the record */

static int rep_isr_mask(uint64_t *ver)
{
    int mask = -1;
    *ver = 0;
    if (r4_dynamic)
        rep_sync_members();
    for (int i = 0; i < nn; i++) {
        pid_t pid;
        node_snap(i, &pid, NULL, NULL);
        struct view v;
        if (pid <= 0 || node_paused(i) || view_get(i, &v, 2000) != 0)
            continue;
        for (uint32_t k = 0; k < v.m.nvolumes; k++) {
            const struct meta_volume *mv = &v.m.volumes[k];
            if (mv->number != rep_number || (mask >= 0 && mv->isr_version <= *ver))
                continue;
            *ver = mv->isr_version;
            mask = 0;
            for (int r = 0; r < rep_n; r++)
                for (uint32_t j = 0; j < mv->nisr; j++)
                    if (mv->isr[j] == atomic_load(&nodes[rep_nodes[r]].id))
                        mask |= 1 << r;
        }
        view_free(&v);
    }
    return mask;
}

/* The filler: inserts of 50-1550 rows to "kvr.fill" at a frontier that only moves ahead, cycling through spacings of
 * 1, 50, 3 and 8 ms every 16 acknowledged batches (classes: each phase crosses out of the previous class's band within
 * seconds, avoiding long in-band streaks at 1 ms where 60 s of timestamps takes ~75 batches), most of them large
 * writes that the driver ships as files (prepared-before-commit). Each batch is recorded (fbatch) and checked in every
 * replica directory at the end (fill_check): whole or absent, whole when acknowledged, absent when refused. */
static void *fill_writer(void *arg)
{
    (void)arg;
    static const int spacing[4] = {1, 50, 3, 8};
    int64_t *ts = malloc(1600 * sizeof *ts), front = FILL_BASE;
    float *val = malloc(1600 * sizeof *val);
    if (!ts || !val)
        die(2, "out of memory");
    uint64_t r = mix(seed * 77 + 5), ok_n = 0;
    tsdbc *c = NULL;
    tsdb_sid sid = 0;
    while (atomic_load(&kv_run)) {
        if (!c) {
            if (connect_node(atomic_load(&kv_leader), 0, &c) != 0 || tsdbc_series(c, "kvr.fill", 0, &sid) != 0) {
                if (c)
                    tsdbc_close(c);
                c = NULL;
                usleep(30000);
                continue;
            }
        }
        int n = 50 + (int)(mix(r += 1) % 1501);
        int sp = spacing[(ok_n / 16 + seed) % 4];
        for (int j = 0; j < n; j++) {
            ts[j] = front;
            val[j] = (float)(j % 997);
            front += sp;
        }
        if (nfb == cfb) {
            cfb = cfb ? 2 * cfb : 1024;
            if (!(fb = realloc(fb, cfb * sizeof *fb)))
                die(2, "out of memory");
        }
        struct fbatch *b = &fb[nfb++];
        *b = (struct fbatch){.ts0 = ts[0], .ts1 = ts[n - 1], .begin = now_ns(), .end = INT64_MAX, .n = n, .st = WS_INDET};
        int rc = tsdbc_insert_series(c, sid, ts, val, (size_t)n);
        if (rc == 0) {
            b->st = WS_OK;
            b->end = now_ns();
            ok_n++;
            atomic_fetch_add(&fill_ok, 1);
        } else {
            if (rc == TSDB_ERR_UNAVAILABLE || rc == TSDB_ERR_MOVED || rc == TSDB_ERR_INVALID || rc == TSDB_ERR_DROPPED ||
                rc == TSDB_ERR_NOTFOUND || rc == TSDB_ERR_DENIED) {
                b->st = WS_FAIL; /* refused: definitely not applied (as in kv_writer) */
                b->end = now_ns();
            }
            atomic_fetch_add(&fill_err, 1);
            tsdbc_close(c);
            c = NULL;
        }
        usleep((useconds_t)(40000 + mix(r += 1) % 80000));
    }
    if (c)
        tsdbc_close(c);
    free(ts);
    free(val);
    return NULL;
}

static void *fill_writer(void *arg);
static void kv_start(void)
{
    for (int i = 0; i < MAXN; i++)
        for (int role = 0; role < 2; role++)
            atomic_store(&via_entry[i][role], -1);
    atomic_store(&kv_run, 1);
    for (int i = 0; i < nhists; i++) {
        pthread_create(&kv_threads[nkv_threads++], NULL, kv_writer, (void *)(intptr_t)i);
        pthread_create(&kv_threads[nkv_threads++], NULL, kv_reader, (void *)(intptr_t)i);
    }
    if (want_rep)
        pthread_create(&kv_threads[nkv_threads++], NULL, fill_writer, NULL);
}

static void kv_stop(void)
{
    atomic_store(&kv_run, 0);
    for (int i = 0; i < nkv_threads; i++)
        pthread_join(kv_threads[i], NULL);
    nkv_threads = 0;
}

/* the final state of node i's series, from the node itself (its true port), retried while it settles */
static void kv_final(int i)
{
    struct hist *h = &hists[i];
    int64_t t0 = now_ms();
    while (now_ms() - t0 < 30000) {
        tsdbc *c = NULL;
        tsdb_sid sid;
        if (connect_node(hist_target(i), 1, &c) == 0) {
            struct rd rd;
            memset(&rd, 0, sizeof rd);
            if (kv_resolve(c, i, &sid) == 0 && kv_read_all(c, sid, &rd) == 0) {
                memcpy(h->final, rd.seen, sizeof h->final);
                h->have_final = !rd.stray;
                tsdbc_close(c);
                if (h->have_final)
                    return;
                die(1, "the final read of %s has a timestamp that is no key", h->name);
            }
            tsdbc_close(c);
        }
        usleep(200000);
    }
    die(1, "node %d: no final read of %s within 30 s", hist_target(i), h->name);
}

static int cmp_i64pair(const void *a, const void *b)
{
    int64_t x = ((const int64_t *)a)[0], y = ((const int64_t *)b)[0];
    return x < y ? -1 : x > y;
}

enum { V_DURABLE, V_VALID, V_ATOMIC, V_STALE, V_MONO, V_RYW, V_OLD, V_KINDS };
static const char *const viol_name[V_KINDS] = {"durability", "validity", "atomic visibility", "stale read", "monotonic reads",
                                               "read-your-writes", "old frame"};
static int viol_by[V_KINDS];

#define VIOL(kind, ...)                                                                                                   \
    do {                                                                                                              \
        viol++; /* three examples of every kind, then only the counts (a flood of one kind hides the others) */         \
        if (viol_by[kind]++ < 3) {                                                                                             \
            fprintf(stderr, "jepsen-cluster: %s: ", h->name);                                                         \
            fprintf(stderr, __VA_ARGS__);                                                                             \
            fputc('\n', stderr);                                                                                      \
        }                                                                                                             \
    } while (0)

static const char *const ws_name[] = {"indeterminate", "acknowledged", "refused"};
static void trace_op(const struct hist *h, const char *what, uint32_t id)
{
    if (!trace_on || id == 0 || id > h->nw)
        return;
    const struct wr *x = &h->w[id - 1];
    fprintf(stderr, "jepsen-cluster:   %s: write %u to node %d, [%lld, %lld] ms, %s\n", what, id, x->node,
            (long long)(x->begin / 1000000), x->end == INT64_MAX ? -1LL : (long long)(x->end / 1000000), ws_name[x->st]);
}
/* the acknowledged write of key k that ended before `t` with the latest begin */
static uint32_t trace_acked_before(const struct hist *h, int k, int64_t t)
{
    uint32_t best = 0;
    for (uint32_t id = 1; id <= h->nw; id++) {
        const struct wr *x = &h->w[id - 1];
        int has = 0;
        for (int j = 0; j < x->nk; j++)
            has |= x->keys[j] == k;
        if (has && x->st == WS_OK && x->end < t && (!best || x->begin > h->w[best - 1].begin))
            best = id;
    }
    return best;
}
static void trace_read(const struct hist *h, const char *what, const struct rd *rd)
{
    if (trace_on)
        fprintf(stderr, "jepsen-cluster:   %s: node %d, [%lld, %lld] ms\n", what, rd->node, (long long)(rd->begin / 1000000),
                (long long)(rd->end / 1000000));
    (void)h;
}

/* kv-via, fwdstall (nem_fwdstall): the windows in which an entry node held every frame before its send, so that every
 * write that began in the first part of one was older than fwd_max_age (1 s) when the stall ended. The entry node must
 * then answer it UNAVAILABLE (the frame is too old to send: its client may have resent it), definitely not applied;
 * an acknowledged write there was sent late (the fwdoldframe mutant). */
struct stall_win {
    int node;
    int64_t ts, te; /* ns: the stall file existed from ts to te */
};
#define MAXSTALLS 256
/* A request in flight when the file appeared (its frame not yet at the entry node's stall) began a little before ts and is
 * held all the same, and then the writer begins nothing else until te. Such a request took a second and more, which
 * only a held one does: so the window starts STALL_LEAD_NS early, and a write must have lasted 1.3 s. */
#define STALL_LEAD_NS 100000000LL
#define STALL_OLD_MS 1500 /* a write begun this long before te was held past fwd_max_age (1 s), with 500 ms to spare */
static struct stall_win stalls[MAXSTALLS];
static int nstalls;

struct del_iv {
    int64_t begin, end, max_end;
};

static int cmp_del_iv(const void *a, const void *b)
{
    int64_t x = ((const struct del_iv *)a)->begin, y = ((const struct del_iv *)b)->begin;
    return x < y ? -1 : x > y;
}

static int hist_has_del_covering(const struct del_iv *d, size_t n, int64_t min_end, int64_t max_begin)
{
    if (!n)
        return 0;
    size_t lo = 0, hi = n;
    while (lo < hi) {
        size_t mid = (lo + hi) / 2;
        if (d[mid].begin <= max_begin)
            lo = mid + 1;
        else
            hi = mid;
    }
    return lo > 0 && d[lo - 1].max_end >= min_end;
}

/* Checks 1-5 of the header over one history. Returns the number of violations. `r[0]` is the one session of kv-local. */
static int check_hist(struct hist *h, uint64_t *seen_indet_applied)
{
    int viol = 0;
    uint32_t nw = h->nw;
    struct wr *w = h->w;
    uint8_t *seen = calloc(nw + 1, 1);
    if (!seen)
        die(2, "out of memory");
    for (int s = 0; s < MAXSESS; s++)
        for (uint32_t j = 0; j < h->nr[s]; j++)
            for (int k = 0; k < KEYS; k++) {
                uint32_t v = h->r[s][j].seen[k];
                if (v)
                    seen[v <= nw ? v : 0] = 1;
            }
    for (int k = 0; k < KEYS; k++)
        if (h->final[k])
            seen[h->final[k] <= nw ? h->final[k] : 0] = 1;
    /* 2: validity of what was seen */
#define VALID(v, k, rend, what)                                                                                       \
    do {                                                                                                              \
        uint32_t v_ = (v);                                                                                            \
        if (v_ > nw)                                                                                                  \
            VIOL(V_VALID, "%s: key %d shows %u, a write nobody made", what, k, v_);                                            \
        else {                                                                                                        \
            struct wr *w_ = &w[v_ - 1];                                                                               \
            int has_ = 0;                                                                                             \
            for (int j_ = 0; j_ < w_->nk; j_++)                                                                       \
                has_ |= w_->keys[j_] == (k);                                                                          \
            if (w_->is_del)                                                                                           \
                VIOL(V_VALID, "%s: key %d shows %u, which was a delete", what, k, v_);                                \
            else if (!has_)                                                                                           \
                VIOL(V_VALID, "%s: key %d shows write %u, which did not write that key", what, k, v_);                         \
            else if (w_->st == WS_FAIL)                                                                                \
                VIOL(V_VALID, "%s: key %d shows write %u, which was refused (definitely not applied)", what, k, v_);           \
            else if (w_->begin > (rend))                                                                              \
                VIOL(V_VALID, "%s: key %d shows write %u before it began", what, k, v_);                                       \
        }                                                                                                             \
    } while (0)
    for (int s = 0; s < MAXSESS; s++)
        for (uint32_t j = 0; j < h->nr[s]; j++) {
            struct rd *rd = &h->r[s][j];
            if (rd->stray)
                VIOL(V_VALID, "read %u: a timestamp that is no key", j);
            for (int k = 0; k < KEYS; k++)
                if (rd->seen[k])
                    VALID(rd->seen[k], k, rd->end, "validity");
        }
    for (int k = 0; k < KEYS; k++)
        if (h->final[k])
            VALID(h->final[k], k, INT64_MAX, "validity (final)");
    /* 1: durability of the final state against every applied write and acknowledged delete */
    int64_t mb[KEYS], max_del[KEYS];
    int has[KEYS] = {0}, has_del[KEYS] = {0};
    for (int k = 0; k < KEYS; k++) {
        mb[k] = INT64_MIN;
        max_del[k] = INT64_MIN;
    }
    for (uint32_t id = 1; id <= nw; id++) {
        struct wr *x = &w[id - 1];
        if (x->is_del) {
            if (x->st == WS_OK)
                for (int j = 0; j < x->nk; j++) {
                    has_del[(int)x->keys[j]] = 1;
                    if (x->begin > max_del[(int)x->keys[j]])
                        max_del[(int)x->keys[j]] = x->begin;
                }
            continue;
        }
        int applied = x->st == WS_OK || (x->st == WS_INDET && seen[id]);
        if (x->st == WS_INDET && seen[id])
            (*seen_indet_applied)++;
        for (int j = 0; applied && j < x->nk; j++) {
            has[(int)x->keys[j]] = 1;
            if (x->begin > mb[(int)x->keys[j]])
                mb[(int)x->keys[j]] = x->begin;
        }
    }
    /* Per-key index of non-failed deletes sorted by begin with prefix max(end), for O(log D) covering checks. */
    struct del_iv *dels[KEYS];
    size_t ndels[KEYS];
    for (int k = 0; k < KEYS; k++) {
        size_t cnt = 0;
        for (uint32_t id = 1; id <= nw; id++)
            if (w[id - 1].is_del && w[id - 1].st != WS_FAIL)
                for (int j = 0; j < w[id - 1].nk; j++)
                    cnt += w[id - 1].keys[j] == k;
        dels[k] = cnt ? malloc(cnt * sizeof *dels[k]) : NULL;
        if (cnt && !dels[k])
            die(2, "out of memory");
        size_t m = 0;
        for (uint32_t id = 1; id <= nw; id++)
            if (w[id - 1].is_del && w[id - 1].st != WS_FAIL)
                for (int j = 0; j < w[id - 1].nk; j++)
                    if (w[id - 1].keys[j] == k) {
                        int64_t e = w[id - 1].st == WS_INDET ? INT64_MAX : w[id - 1].end;
                        dels[k][m++] = (struct del_iv){.begin = w[id - 1].begin, .end = e, .max_end = e};
                    }
        if (m > 1)
            qsort(dels[k], m, sizeof *dels[k], cmp_del_iv);
        for (size_t j = 1; j < m; j++)
            if (dels[k][j].max_end < dels[k][j - 1].max_end)
                dels[k][j].max_end = dels[k][j - 1].max_end;
        ndels[k] = m;
    }
    if (h->have_final)
        for (int k = 0; k < KEYS; k++) {
            uint32_t v = h->final[k];
            if (has[k] && v == 0 && !hist_has_del_covering(dels[k], ndels[k], mb[k], INT64_MAX))
                VIOL(V_DURABLE, "durability: key %d is empty in the final state, but an applied write wrote it (a lost write)", k);
            else if (has[k] && v && v <= nw && w[v - 1].end < mb[k])
                VIOL(V_DURABLE, "durability: key %d ends with write %u, older than an applied write of the key (a lost write)", k, v);
            else if (has_del[k] && v && v <= nw && w[v - 1].end < max_del[k])
                VIOL(V_DURABLE, "durability: key %d ends with write %u, older than an acknowledged delete of the key", k, v);
        }
    /* 4 (the acknowledged ops of a key by their end, with the latest begin so far), then 3 and 5 per read */
    int64_t *ack[KEYS];
    size_t nack[KEYS];
    for (int k = 0; k < KEYS; k++) {
        size_t cnt = 0;
        for (uint32_t id = 1; id <= nw; id++)
            if (w[id - 1].st == WS_OK)
                for (int j = 0; j < w[id - 1].nk; j++)
                    cnt += w[id - 1].keys[j] == k;
        ack[k] = malloc((cnt + 1) * 2 * sizeof(int64_t));
        if (!ack[k])
            die(2, "out of memory");
        size_t m = 0;
        for (uint32_t id = 1; id <= nw; id++)
            if (w[id - 1].st == WS_OK)
                for (int j = 0; j < w[id - 1].nk; j++)
                    if (w[id - 1].keys[j] == k) {
                        ack[k][2 * m] = w[id - 1].end;
                        ack[k][2 * m + 1] = w[id - 1].begin;
                        m++;
                    }
        qsort(ack[k], m, 2 * sizeof(int64_t), cmp_i64pair);
        for (size_t j = 1; j < m; j++)
            if (ack[k][2 * j + 1] < ack[k][2 * j - 1])
                ack[k][2 * j + 1] = ack[k][2 * j - 1]; /* now the latest begin among those that ended no later */
        nack[k] = m;
    }
    for (int s = 0; s < MAXSESS; s++) {
        struct rd *prev = NULL;
        for (uint32_t j = 0; j < h->nr[s]; j++) {
            struct rd *rd = &h->r[s][j];
            /* 6 (kv-via): a client's read on the connection of its acknowledged write shows that write or a newer one.
             * Deliberately stricter than 4 about an earlier write of the same key whose outcome was unknown: check 4
             * lets it land at any time, but the entry node and the owner refuse a frame older than fwd_max_age, so an
             * old frame applied after the client's later acknowledged write and then read back is the anomaly (review
             * F5: a proxy that delays a frame without bound would show it as well; none of the nemeses does) */
            if (rd->own && rd->own <= nw)
                for (int q = 0; q < w[rd->own - 1].nk; q++) {
                    int k = w[rd->own - 1].keys[q];
                    if (rd->seen[k] < rd->own)
                        VIOL(V_RYW, "read-your-writes: key %d shows %s after the client's own acknowledged write %u (read %u, "
                                    "answered by node %d)", k, rd->seen[k] ? "an older write" : "nothing", rd->own, j,
                             rd->node);
                }
            for (int k = 0; k < KEYS; k++) {
                uint32_t v = rd->seen[k];
                /* 4: the writes/deletes of the key acknowledged before this read began */
                size_t lo = 0, hi = nack[k];
                while (lo < hi) {
                    size_t mid = (lo + hi) / 2;
                    if (ack[k][2 * mid] < rd->begin)
                        lo = mid + 1;
                    else
                        hi = mid;
                }
                if (lo > 0) {
                    int pr = viol_by[V_STALE] < 3;
                    if (v == 0 && !hist_has_del_covering(dels[k], ndels[k], ack[k][2 * (lo - 1) + 1], rd->end))
                        VIOL(V_STALE, "stale read: key %d is empty in a read that began after it was written and acknowledged "
                                     "(read %u, answered by node %d)", k, j, rd->node);
                    else if (v && v <= nw && w[v - 1].end < ack[k][2 * (lo - 1) + 1])
                        VIOL(V_STALE, "stale read: key %d shows write %u, older than an acknowledged write of the key (read %u, "
                                     "answered by node %d)", k, v, j, rd->node);
                    else
                        pr = 0;
                    if (pr) {
                        trace_read(h, "the read", rd);
                        trace_op(h, "it saw", v);
                        trace_op(h, "acknowledged before it", trace_acked_before(h, k, rd->begin));
                    }
                }
                /* 3: what a write that is seen did at its other keys */
                if (v && v <= nw)
                    for (int q = 0; q < w[v - 1].nk; q++) {
                        int k2 = w[v - 1].keys[q];
                        uint32_t v2 = rd->seen[k2];
                        if ((v2 == 0 && !hist_has_del_covering(dels[k2], ndels[k2], w[v - 1].begin, rd->end)) ||
                            (v2 != 0 && v2 <= nw && w[v2 - 1].end < w[v - 1].begin))
                            VIOL(V_ATOMIC, "atomic visibility: read %u sees write %u at key %d, but %s at key %d", j, v, k,
                                 v2 ? "an older write" : "nothing", k2);
                    }
                /* 5: monotonic reads of a session */
                if (prev && prev->seen[k] && prev->seen[k] <= nw) {
                    uint32_t pv = prev->seen[k];
                    if ((v == 0 && !hist_has_del_covering(dels[k], ndels[k], w[pv - 1].begin, rd->end)) ||
                        (v != 0 && v <= nw && w[v - 1].end < w[pv - 1].begin)) {
                        int pr = viol_by[V_MONO] < 3;
                        VIOL(V_MONO, "monotonic reads: key %d went back from write %u to %s", k, pv, v ? "an older one" : "nothing");
                        if (pr) {
                            trace_read(h, "the earlier read", prev);
                            trace_read(h, "the later read", rd);
                            trace_op(h, "the earlier read saw", pv);
                            trace_op(h, "the later read saw", v);
                        }
                    }
                }
            }
            prev = rd;
        }
    }
    /* 7 (kv-via, fwdstall): no write held at its entry node past fwd_max_age was applied. Known imprecision (review F6):
     * a write sent just before the file appeared (inside STALL_LEAD_NS) that waited 1.3 s or more on a slow commit
     * and was acknowledged near te matches without being an old frame; nothing else but the nemesis slows a write that
     * much in a quiet run, and the lead is what lets a writer stuck in flight when the file appeared be seen at all */
    for (int q = 0; q < nstalls; q++)
        for (uint32_t id = 1; id <= nw; id++) {
            struct wr *x = &w[id - 1];
            if (x->node == stalls[q].node && x->st == WS_OK && x->begin >= stalls[q].ts - STALL_LEAD_NS &&
                x->begin <= stalls[q].te - (int64_t)STALL_OLD_MS * 1000000 && x->end >= stalls[q].te - 200000000 &&
                x->end - x->begin >= 1300000000LL)
                VIOL(V_OLD, "old frame: write %u, sent to node %d at %lld ms, was held there until %lld ms (fwd_max_age is "
                            "1000 ms) and acknowledged at %lld ms: a frame past its age was applied", id, x->node,
                     (long long)(x->begin / 1000000), (long long)(stalls[q].te / 1000000), (long long)(x->end / 1000000));
        }
    for (int k = 0; k < KEYS; k++) {
        free(ack[k]);
        free(dels[k]);
    }
    free(seen);
    return viol;
}

/* ------------------------------------------------------------------ replicas equal (the hook of r3d and r3e) */

struct snapshot {
    char name[96];
    size_t n;
    int64_t *ts;
    float *v;
};
struct snaps {
    struct snapshot *s;
    size_t n, cap;
};
struct fe_ctx {
    tsdb *db;
    struct snaps *out;
};
static int fe_collect(void *ctx, tsdb_sid id)
{
    struct fe_ctx *c = ctx;
    tsdb_points p;
    memset(&p, 0, sizeof p);
    if (tsdb_query_points(c->db, id, INT64_MIN, INT64_MAX, &p) != 0)
        return 1;
    if (c->out->n == c->out->cap) {
        c->out->cap = c->out->cap ? c->out->cap * 2 : 16;
        c->out->s = realloc(c->out->s, c->out->cap * sizeof *c->out->s);
    }
    struct snapshot *s = &c->out->s[c->out->n++];
    snprintf(s->name, sizeof s->name, "%s", tsdb_series_name(c->db, id));
    s->n = p.n;
    s->ts = malloc((p.n + 1) * sizeof *s->ts);
    s->v = malloc((p.n + 1) * sizeof *s->v);
    memcpy(s->ts, p.ts, p.n * sizeof *s->ts);
    memcpy(s->v, p.values, p.n * sizeof *s->v);
    tsdb_points_free(&p);
    return 0;
}
static int cmp_snap(const void *a, const void *b) { return strcmp(((const struct snapshot *)a)->name, ((const struct snapshot *)b)->name); }
static void snaps_free(struct snaps *s)
{
    for (size_t i = 0; i < s->n; i++) {
        free(s->s[i].ts);
        free(s->s[i].v);
    }
    free(s->s);
    memset(s, 0, sizeof *s);
}
static int snaps_take(const char *dir, struct snaps *out)
{
    tsdb *db;
    tsdb_options o;
    tsdb_options_init(&o);
    memset(out, 0, sizeof *out);
    if (tsdb_open(dir, &o, &db) != 0)
        return -1;
    struct fe_ctx c = {db, out};
    int rc = tsdb_series_foreach(db, fe_collect, &c);
    if (rc == 0 && out->n)
        qsort(out->s, out->n, sizeof *out->s, cmp_snap);
    tsdb_close(db);
    return rc;
}
static int cv_collect(void *ctx, const char *name, const int64_t *ts, const float *v, size_t n)
{
    struct snaps *out = ctx;
    if (out->n == out->cap) {
        out->cap = out->cap ? out->cap * 2 : 16;
        out->s = realloc(out->s, out->cap * sizeof *out->s);
        if (!out->s)
            die(2, "out of memory");
    }
    struct snapshot *s = &out->s[out->n++];
    snprintf(s->name, sizeof s->name, "%s", name);
    s->n = n;
    s->ts = malloc((n + 1) * sizeof *s->ts);
    s->v = malloc((n + 1) * sizeof *s->v);
    if (!s->ts || !s->v)
        die(2, "out of memory");
    memcpy(s->ts, ts, n * sizeof *ts);
    memcpy(s->v, v, n * sizeof *v);
    return 0;
}
/* a cluster volume's directory, opened read-only in place (tests/cvol_check.c) */
static int snaps_take_cvol(const char *dir, struct snaps *out)
{
    memset(out, 0, sizeof *out);
    int rc = cvol_rows(dir, cv_collect, out);
    if (rc == 0 && out->n)
        qsort(out->s, out->n, sizeof *out->s, cmp_snap);
    return rc;
}
static int snaps_diff(const struct snaps *a, const struct snaps *b, const char *la, const char *lb)
{
    int diff = 0;
    if (a->n != b->n) {
        fprintf(stderr, "jepsen-cluster: %s has %zu series, %s has %zu\n", la, a->n, lb, b->n);
        return 1;
    }
    for (size_t i = 0; i < a->n; i++) {
        const struct snapshot *x = &a->s[i], *y = &b->s[i];
        if (strcmp(x->name, y->name) || x->n != y->n ||
            (x->n && (memcmp(x->ts, y->ts, x->n * sizeof *x->ts) || memcmp(x->v, y->v, x->n * sizeof *x->v)))) {
            fprintf(stderr, "jepsen-cluster: series %s differs: %s has %zu rows, %s has %s %zu\n", x->name, la, x->n, lb,
                    y->name, y->n);
            diff++;
        }
    }
    return diff;
}

/* Every replica directory of a volume, opened in-process after a clean stop: the same series, the same rows, and the
 * same again after tsdb_optimize of each (design-cluster.md 13.2). Returns the number of differences. */
static int replicas_equal(const char *const *dirs, int n, int cluster)
{
    int diff = 0;
    struct snaps first, cur;
    memset(&first, 0, sizeof first);
    for (int pass = 0; pass < 2 - cluster; pass++) { /* a replica directory is only read: no tsdb_optimize there */
        if (pass == 1)
            for (int i = 0; i < n; i++) {
                tsdb *db;
                tsdb_options o;
                tsdb_options_init(&o);
                if (tsdb_open(dirs[i], &o, &db) != 0 || tsdb_optimize(db) != 0) {
                    fprintf(stderr, "jepsen-cluster: cannot optimize %s\n", dirs[i]);
                    return diff + 1;
                }
                tsdb_close(db);
            }
        for (int i = 0; i < n; i++) {
            if ((cluster ? snaps_take_cvol(dirs[i], &cur) : snaps_take(dirs[i], &cur)) != 0) {
                fprintf(stderr, "jepsen-cluster: cannot read %s\n", dirs[i]);
                return diff + 1;
            }
            if (i == 0) {
                snaps_free(&first);
                first = cur;
            } else {
                diff += snaps_diff(&first, &cur, dirs[0], dirs[i]);
                snaps_free(&cur);
            }
        }
    }
    snaps_free(&first);
    return diff;
}

#include "cluster_lossy.h"

/* The replica directories of the replicated volume (kv, classes): node directory/v<number>, the leader's among them. */
static int replica_dirs(const char **dirs, int max)
{
    int n = 0;
    for (int r = 0; want_rep && r < rep_n && n < max; r++)
        dirs[n++] = rep_dir[r];
    return n;
}

/* The keys of history h in a replica's snapshot (as kv_read_all reads them through a client). */
static void snap_seen(const struct snaps *sn, const char *name, uint32_t *seen, int *stray)
{
    memset(seen, 0, KEYS * sizeof *seen);
    *stray = 0;
    for (size_t i = 0; i < sn->n; i++) {
        if (strcmp(sn->s[i].name, name))
            continue;
        for (size_t j = 0; j < sn->s[i].n; j++) {
            int k = ts_key(sn->s[i].ts[j]);
            if (k < 0)
                *stray = 1;
            else if (!isnan(sn->s[i].v[j]))
                seen[k] = (uint32_t)sn->s[i].v[j];
        }
    }
}

static int check_hist(struct hist *h, uint64_t *seen_indet_applied);

/* The filler's rows in one replica's state against its batches: a large insert is all or nothing, so every batch is
 * whole (each row at its timestamp with its value) or absent; an acknowledged one is whole where `in_isr` (its commit
 * point counted every member of the ISR: rep_isr_mask), a refused one absent; a row outside every batch is stray. This
 * holds after the terminal crash point too, which is where it matters: prepared-before-commit and class-switch cut a
 * large write or a switch in the middle. --mutant rep-half-batch drops half of one acknowledged batch from the last
 * replica's count. Returns the violations; counts the indeterminate batches this replica applied into *indet_applied. */
static int fill_check(const struct snaps *sn, int r, int in_isr, uint64_t *indet_applied)
{
    const struct snapshot *x = NULL;
    for (size_t i = 0; i < sn->n; i++)
        if (!strcmp(sn->s[i].name, "kvr.fill"))
            x = &sn->s[i];
    int *cnt = calloc(nfb + 1, sizeof *cnt), bad = 0;
    if (!cnt)
        die(2, "out of memory");
    size_t b = 0;
    for (size_t j = 0; x && j < x->n; j++) {
        int64_t t = x->ts[j];
        if (j && t <= x->ts[j - 1]) {
            fprintf(stderr, "jepsen-cluster: replica %s: kvr.fill's rows are out of order at %" PRId64 "\n", rep_dir[r], t);
            bad++;
            break;
        }
        while (b < nfb && fb[b].ts1 < t)
            b++;
        if (b == nfb || t < fb[b].ts0) {
            if (bad++ < 5)
                fprintf(stderr, "jepsen-cluster: replica %s: kvr.fill has a row at %" PRId64 " that no batch wrote\n",
                        rep_dir[r], t);
            continue;
        }
        if (x->v[j] != (float)(cnt[b] % 997) && bad++ < 5)
            fprintf(stderr, "jepsen-cluster: replica %s: kvr.fill batch %zu row %d holds %g, written %d\n", rep_dir[r], b,
                    cnt[b], (double)x->v[j], cnt[b] % 997);
        cnt[b]++;
    }
    if (r == rep_n - 1 && !strcmp(mutant, "rep-half-batch"))
        for (size_t i = 0; i < nfb; i++)
            if (fb[i].st == WS_OK && cnt[i] == fb[i].n) {
                cnt[i] /= 2;
                break;
            }
    for (size_t i = 0; i < nfb; i++) {
        const char *why = NULL;
        if (cnt[i] != 0 && cnt[i] != fb[i].n)
            why = "half of a large write";
        else if (fb[i].st == WS_OK && cnt[i] == 0 && in_isr)
            why = "an acknowledged large write is missing";
        else if (fb[i].st == WS_FAIL && cnt[i] != 0)
            why = "a refused large write was applied";
        else if (fb[i].st == WS_INDET && cnt[i])
            ++*indet_applied;
        if (why && bad++ < 5)
            fprintf(stderr, "jepsen-cluster: replica %s: %s: kvr.fill batch %zu [%" PRId64 ", %" PRId64 "] (%s) holds %d of "
                    "its %d rows\n", rep_dir[r], why, i, fb[i].ts0, fb[i].ts1,
                    fb[i].st == WS_OK ? "acknowledged" : fb[i].st == WS_FAIL ? "refused" : "indeterminate", cnt[i], fb[i].n);
    }
    free(cnt);
    return bad;
}

/* kv and classes, after the clean stop: every replica directory, read in place, against the history. With the leader
 * live to the end (its final read in h->final; the end waited for a whole ISR) each replica holds exactly the keys of
 * that read; after the terminal crash point (no final read) each replica's state passes checks 1 and 2 as a final
 * state, alone, where `isr` (a mask of the replicas in kvr's last ISR) has it, and check 2 only where not: a replica
 * that left the ISR was not needed for what the leader acknowledged since. --mutant rep-lost-write takes an
 * acknowledged write out of the state of the last replica (after the terminal point: the last one in the ISR). Returns
 * the differences and violations. */
static int rep_check(int terminal, int isr, int *viol)
{
    int bad = 0, plant = rep_n - 1;
    if (terminal)
        for (int r = 0; r < rep_n; r++)
            if (isr & 1 << r)
                plant = r;
    for (int r = 0; r < rep_n; r++) {
        int in_isr = !terminal || (isr & 1 << r);
        if (!in_isr)
            printf("jepsen-cluster: replica %s is not in kvr's last ISR: checked for validity and whole-or-absent large "
                   "writes, not for every acknowledged write\n", rep_dir[r]);
        struct snaps sn;
        int rc = snaps_take_cvol(rep_dir[r], &sn);
        if (rc != 0) {
            fprintf(stderr, "jepsen-cluster: cannot read the replica %s read-only: %d\n", rep_dir[r], rc);
            bad++;
            continue;
        }
        for (int i = 0; i < nhists; i++) {
            struct hist *h = &hists[i];
            uint32_t seen[KEYS];
            int stray;
            snap_seen(&sn, h->name, seen, &stray);
            if (r == plant && !strcmp(mutant, "rep-lost-write"))
                for (int k = 0; k < KEYS; k++)
                    if (seen[k] && seen[k] <= h->nw && h->w[seen[k] - 1].st == WS_OK) {
                        seen[k] = 0;
                        break;
                    }
            if (stray) {
                fprintf(stderr, "jepsen-cluster: replica %s: %s has a timestamp that is no key\n", rep_dir[r], h->name);
                bad++;
            }
            if (!terminal) {
                for (int k = 0; k < KEYS; k++)
                    if (seen[k] != h->final[k]) {
                        fprintf(stderr, "jepsen-cluster: replica %s: %s key %d holds write %u, the leader's final read %u\n",
                                rep_dir[r], h->name, k, seen[k], h->final[k]);
                        bad++;
                        break;
                    }
                continue;
            }
            /* the replica's state as the final state, the reads left out (they were checked once already) */
            uint32_t nr[MAXSESS], fin[KEYS];
            char name[sizeof h->name];
            memcpy(nr, h->nr, sizeof nr);
            memcpy(fin, h->final, sizeof fin);
            memcpy(name, h->name, sizeof name);
            memset(h->nr, 0, sizeof h->nr);
            memcpy(h->final, seen, sizeof seen);
            h->have_final = !stray && in_isr; /* check 1 (durability) needs a final state that must hold every write */
            snprintf(h->name, sizeof h->name, "%.20s@n%d", name, rep_nodes[r]);
            uint64_t dummy = 0;
            *viol += check_hist(h, &dummy);
            memcpy(h->nr, nr, sizeof nr);
            memcpy(h->final, fin, sizeof fin);
            memcpy(h->name, name, sizeof name);
            h->have_final = 0;
        }
        uint64_t fapplied = 0;
        int fbad = fill_check(&sn, r, in_isr, &fapplied);
        if (fbad)
            fprintf(stderr, "jepsen-cluster: replica %s: %d violation(s) of the filler's large writes\n", rep_dir[r], fbad);
        else
            printf("jepsen-cluster: replica %s: kvr.fill holds every one of its %zu batches whole or not at all "
                   "(%" PRIu64 " indeterminate applied)\n", rep_dir[r], nfb, fapplied);
        bad += fbad;
        snaps_free(&sn);
    }
    return bad;
}

/* --selftest-replicas: the comparison itself, on two databases made here (no cluster) */
static int selftest_replicas(void)
{
    char a[PATH_MAX + 8], b[PATH_MAX + 8];
    snprintf(a, sizeof a, "%s/ra", rundir);
    snprintf(b, sizeof b, "%s/rb", rundir);
    const char *dirs[2] = {a, b};
    for (int i = 0; i < 2; i++) {
        mkdir(dirs[i], 0755);
        tsdb *db;
        tsdb_options o;
        tsdb_options_init(&o);
        tsdb_sid sid;
        if (tsdb_open(dirs[i], &o, &db) != 0 || tsdb_series_at(db, "s", NULL, &sid) != 0)
            die(2, "selftest-replicas: cannot make %s", dirs[i]);
        for (int j = 0; j < 2000; j++)
            if (tsdb_append(db, sid, KV_BASE_TS + j * 1000, (double)j) != 0)
                die(2, "selftest-replicas: append");
        tsdb_close(db);
    }
    if (replicas_equal(dirs, 2, 0) != 0)
        die(1, "selftest-replicas: two equal databases differ");
    tsdb *db;
    tsdb_options o;
    tsdb_options_init(&o);
    tsdb_sid sid;
    if (tsdb_open(b, &o, &db) != 0 || tsdb_series_at(db, "s", NULL, &sid) != 0 || tsdb_append(db, sid, KV_BASE_TS + 5000000, 1.0) != 0)
        die(2, "selftest-replicas: planting a row");
    tsdb_close(db);
    if (replicas_equal(dirs, 2, 0) == 0)
        die(1, "selftest-replicas: a row that only one replica has went unnoticed");
    printf("selftest-replicas: ok (equal replicas pass, a row on one replica is found)\n");
    return 0;
}

/* ------------------------------------------------------------------ nemeses */

/* The crash points a midcommit round may arm. `placed`: the call exists in server code (r3d and r3e flip it as they
 * place theirs); `window_ms`: how long the armed node may run before the point is called unfired; `leader`: 1, only the
 * leader of a replicated volume passes it (server/repld.c), 2, only a failover passes it (a replica saving a fence, the
 * promoted replica, the deposed leader). Neither is armed by a restart (a restart of the leader would end its
 * leadership, and a failover point would go unfired) but at every node's first start behind a trigger file, once per
 * run (nem_terminal; kv and classes), which makes the failover for a point of 2. */
static struct {
    const char *name;
    int placed, window_ms, leader;
    char r4kind; /* R4's points (added at the start from crashpt.h's names, r4cp): which operation passes it, see nem_terminal_r4 */
} cps[24] = {{"cluster-started", 1, 5000, 0, 0},
           {"serving", 1, 5000, 0, 0},
           {"wal-before-send", 1, 20000, 1, 0},
           {"acked-before-ok", 1, 20000, 1, 0},
           {"prepared-before-commit", 1, 20000, 1, 0},
           {"class-switch", 1, 30000, 1, 0},
           {"fence-saved-before-reply", 1, 30000, 2, 0},
           {"promote-before-epoch", 1, 30000, 2, 0},
           {"depose-before-reopen", 1, 30000, 2, 0}};
static int ncps = 9;
#define NCPS ncps
/* R4's crash points by the name server/crashpt.h gives them: a point is a terminal point only when the track that
 * placed it has added it there and a nemesis of this run provides its operation (S: a replica back after longdown or
 * rebuild takes a snapshot, T: a planned transfer, M: a move) */
static const struct {
    const char *name;
    char kind;
} r4cp[] = {{"snap-received", 'S'}, {"snap-swapped", 'S'}, {"set-removed", 'M'},
            {"transfer-ready", 'T'}, {"move-added", 'M'}, {"move-shrunk", 'M'}};
static int r4_cp_ok(int k)
{
    char c = cps[k].r4kind;
    return !c || (c == 'S' ? (nemeses & (N_LONGDOWN | N_REBUILD)) : (nemeses & N_CHURN));
}

static unsigned fwd_stalls_held;
static unsigned faults[NNEM], restarts, cp_hits, cp_hits_serving, cp_unfired, power_hits, power_idle;
/* every nemesis round must show the effect it is for (a kill that reaped a SIGKILLed child, a pause that left the child
 * stopped, ...): a round that did nothing is a failed run, whatever the checks of the workloads say. */
static int effect_seen;
static char unfired_msg[512];

static void hold_ms(int ms)
{
    for (int t = 0; t < ms; t += 100) {
        check_unexpected_exits();
        usleep(100000);
    }
}

/* a node to kill, power off, pause or arm: kv and classes pick kvr's leader half of the time (a failover under load),
 * `bias_leader` the Raft leader half of the time (of the rest, with kvr) */
static int pick_node(int bias_leader)
{
    int k = atomic_load(&kv_leader), l = atomic_load(&last_leader);
    if (want_via)
        atomic_fetch_add(&via_picks, 1);
    if (want_via && rnd() % 3 == 0) { /* kv-via: a third of the picks go to a node a client is connected to (an entry node) */
        int x = via_pick(0);
        if (x >= 0 && !nodes[x].dead_for_good) {
            atomic_fetch_add(&via_aimed, 1);
            return x;
        }
    }
    if (want_rep && k >= 0 && k < nn && !nodes[k].dead_for_good && rnd() % 2)
        return k;
    if (bias_leader && l >= 0 && l < nn && !nodes[l].dead_for_good && rnd() % 2)
        return l;
    int live[MAXN], nl = 0;
    for (int i = 0; i < nn; i++)
        if (!nodes[i].dead_for_good)
            live[nl++] = i;
    return nl > 0 ? live[rnd_range(0, nl - 1)] : rnd_range(0, nn - 1);
}

static int term_cp = -1, term_fired, term_done, isr_short;
static char term_trigger[PATH_MAX], term_spec[PATH_MAX + 64];

/* a restart before the terminal point keeps the node armed for it: kvr's leader and replicas are restarted too, and any
 * of them may be the one that must end there */
static void restart_node(int i)
{
    int st = 0;
    if (start_node(i, term_cp >= 0 && !term_done ? term_spec : NULL, &st) != 0)
        die(1, "node %d exited with status 0x%x right after a restart (log %s)", i, st, nodes[i].log);
    restarts++;
}

static void nem_kill(void)
{
    int i = pick_node(1);
    if (strcmp(mutant, "nokill")) { /* nokill: planted, nobody is killed */
        int st = stop_node(i, SIGKILL);
        if (WIFSIGNALED(st) && WTERMSIG(st) == SIGKILL) /* the child was alive and the kernel reaped it as killed */
            effect_seen = 1;
        hold_ms(rnd_range(200, 1500));
        restart_node(i);
    } else
        hold_ms(rnd_range(200, 1500));
}

static void nem_power(void)
{
    int i = pick_node(1);
    pid_t pid;
    node_snap(i, &pid, NULL, NULL);
    signal_child(pid, SIGUSR2); /* the shim cuts the power at the node's next file operation */
    int st = await_exit(i, 6000);
    ev("node %d: power cut (status 0x%x)", i, st);
    if (st == -1) { /* no file operation in time: the node goes down as with kill */
        int ks = stop_node(i, SIGKILL);
        power_idle++;
        effect_seen = WIFSIGNALED(ks) && WTERMSIG(ks) == SIGKILL;
    } else if (WIFEXITED(st) && WEXITSTATUS(st) == POWER_EXIT) {
        power_hits++;
        effect_seen = 1;
    } else
        die(1, "node %d ended with status 0x%x after SIGUSR2, not a power loss (log %s)", i, st, nodes[i].log);
    hold_ms(rnd_range(200, 1000));
    restart_node(i);
}

/* Has a live node noticed that member `id` is silent? The leader's `heard` age for it, or the member's state in the
 * metadata: what a pause is meant to cause, seen from outside the paused process. */
static int silence_seen(int paused, uint32_t id)
{
    for (int j = 0; j < nn; j++) {
        if (j == paused)
            continue;
        struct view v;
        if (view_get(j, &v, 500) != 0)
            continue;
        int seen = 0;
        for (uint32_t k = 0; k < v.st.nheard; k++)
            if (v.st.heard[k].id == id && v.st.heard[k].ago_ms >= S.node_timeout_ms / 2)
                seen = 1;
        for (uint32_t k = 0; k < v.m.nmembers; k++)
            if (v.m.members[k].id == id && v.m.members[k].state != META_UP)
                seen = 1;
        view_free(&v);
        if (seen)
            return 1;
    }
    return 0;
}

static unsigned pauses_done, pauses_seen;

static void nem_pause(void)
{
    int i = pick_node(1);
    /* past the node timeout (the others mark it down) or past the lease, from the cluster's own settings */
    int ms = (rnd() % 2 ? (int)S.node_timeout_ms : (int)S.lease_s * 1000) + rnd_range(400, 1200);
    pid_t pid;
    node_snap(i, &pid, NULL, NULL);
    uint32_t id = atomic_load(&nodes[i].id);
    ju_fault(i);
    pause_node(i, 1);
    int stopped = await_stopped(pid, 1, 2000); /* the kernel says it is stopped */
    int witnessed = 0;
    for (int t = 0; t < ms; t += 300) {
        hold_ms(300);
        if (!witnessed && t >= (int)S.node_timeout_ms / 2)
            witnessed = silence_seen(i, id);
    }
    pause_node(i, 0);
    if (!await_stopped(pid, 0, 2000))
        die(1, "node %d is still stopped after SIGCONT", i);
    pauses_done++;
    pauses_seen += witnessed;
    effect_seen = stopped;
}

/* fwdstall (kv-via): the entry node of some client holds every forward before its send (the test hook
 * TSDBD_TEST_FWD_STALL: while the file exists the node stalls there) for longer than fwd_max_age (1 s). A request that
 * reached it meanwhile is too old when the stall ends and must be answered UNAVAILABLE, definitely not applied, and
 * never sent late (check 7 of check_hist). The round is a failure when no write was held a second at the node.
 * The hold must end before the entry's own limit for getting a frame written (--fwd-wait-ms, 2 s): past it the entry
 * takes back a frame that its link has not written yet, so an old frame that a bug sends is mostly not sent at all, and
 * check 7 has nothing to find (with a hold of 2 s the fwdoldframe mutant passed every run on fast servers). */
#define STALL_HOLD_MS 1800
static unsigned fwdstall_once(void)
{
    int i = rnd_range(0, nn - 1), l = atomic_load(&kv_leader);
    if (i == l)
        i = (i + 1) % nn;
    /* the writers are sent to node i (they reconnect at their next request), and the stall starts once one of them is there */
    atomic_store(&via_steer, i);
    int there = 0;
    for (int64_t t0 = now_ms(); !there && now_ms() - t0 < 10000; hold_ms(100))
        there = atomic_load(&via_entry[0][0]) == i || atomic_load(&via_entry[1][0]) == i;
    if (!there)
        die(1, "the fwdstall nemesis: no writer was connected to node %d in 10 s", i);
    ev("fwdstall: node %d picked; writers at %d and %d, readers at %d and %d, kvr's leader %d", i, atomic_load(&via_entry[0][0]),
       atomic_load(&via_entry[1][0]), atomic_load(&via_entry[0][1]), atomic_load(&via_entry[1][1]), atomic_load(&kv_leader));
    char f[PATH_MAX + 16];
    snprintf(f, sizeof f, "%s/fwd-stall", nodes[i].dir);
    int fd = open(f, O_WRONLY | O_CREAT, 0644);
    if (fd < 0)
        die(2, "create %s: %s", f, strerror(errno));
    close(fd);
    int lead0 = atomic_load(&kv_leader), moved = lead0 == i;
    int64_t ts = now_ns();
    for (int t = 0; t < STALL_HOLD_MS; t += 100) {
        hold_ms(100);
        moved |= atomic_load(&kv_leader) != lead0;
    }
    int64_t te = now_ns();
    ev("fwdstall: at the end writers at %d and %d", atomic_load(&via_entry[0][0]), atomic_load(&via_entry[1][0]));
    unlink(f);
    atomic_store(&via_steer, -1);
    hold_ms(300); /* the held requests are answered once the entry node's stall loop sees the file gone */
    moved |= atomic_load(&kv_leader) != lead0;
    unsigned held = 0, inwin = 0, bysort[3] = {0, 0, 0};
    int64_t longest = 0;
    for (int hi = 0; hi < nhists; hi++) {
        struct hist *h = &hists[hi];
        pthread_mutex_lock(&h->mu);
        for (uint32_t id = 1; id <= h->nw; id++) {
            const struct wr *x = &h->w[id - 1];
            if (x->node == i && x->begin >= ts - STALL_LEAD_NS && x->begin <= te) {
                inwin++;
                bysort[x->st]++;
                if (x->end != INT64_MAX && x->end - x->begin > longest)
                    longest = x->end - x->begin;
            }
            held += x->node == i && x->begin >= ts - STALL_LEAD_NS && x->begin <= te - 1000000000LL && x->st != WS_INDET &&
                    x->end - x->begin >= 1000000000LL;
        }
        pthread_mutex_unlock(&h->mu);
    }
    ev("node %d: %u writes began in the window (indeterminate %u, acknowledged %u, refused %u), the longest %lld ms", i,
       inwin, bysort[0], bysort[1], bysort[2], (long long)(longest / 1000000));
    ev("node %d: forwards held %d ms (%u writes held a second or more%s)", i, STALL_HOLD_MS, held,
       moved ? "; kvr's leader changed meanwhile, the window is not checked" : "");
    if (!moved && nstalls < MAXSTALLS)
        stalls[nstalls++] = (struct stall_win){.node = i, .ts = ts, .te = te};
    fwd_stalls_held += held;
    return held;
}

/* A round that holds no write at its node (the writers were between two connections, or a leader change took the
 * window) is tried again, up to 3 times; the miss is counted and printed. A stall that never holds anything fails. */
static unsigned fwd_stall_misses;
static void nem_fwdstall(void)
{
    for (int attempt = 0; attempt < 3 && !effect_seen; attempt++) {
        effect_seen = fwdstall_once() > 0;
        fwd_stall_misses += !effect_seen;
    }
}

/* ------------------------------------------------------------------ R4's nemeses */

static unsigned kill2_rep, kill2_done, slow_done, longdown_done, longdown_snaps, rebuild_done, rebuild_ok, rebuild_snaps,
    rebuild_void, churn_moves, churn_transfers, churn_refused, churn_cancels, churn_landed;

/* an admin op to some running node, which follows the Raft leader (the R4 ops are the leader's) */
static int admin_any(int op, const void *req, size_t rl, int timeout_ms)
{
    int start = rnd_range(0, nn - 1);
    for (int k = 0; k < nn; k++) {
        int i = (start + k) % nn;
        pid_t pid;
        node_snap(i, &pid, NULL, NULL);
        if (pid > 0 && !node_paused(i) && !nodes[i].dead_for_good && atomic_load(&nodes[i].id) != 0)
            return admin_real(i, op, req, rl, 1, timeout_ms);
    }
    die(2, "no node is running for an admin op");
    return -1;
}

/* The inode of node i's directory of kvr (0: none). An installed snapshot swaps v<N>.snap in for v<N> (src/snapshot.c,
 * snap_install: rename, never a copy into the old one), so a replica that took one has another inode afterwards, and a
 * replica that caught up from the log, was restarted or was only slowed never does. This is the evidence of a
 * snapshot that needs no log line: the only line with "installed" in the tree is a refusal (src/snapshot.c, a staged
 * path that is not v<N>.snap), and a successful install prints none. The old directory is removed only after the new
 * one exists, so the two never share an inode number. */
static unsigned long long vdir_ino(int i)
{
    char vd[PATH_MAX + 64];
    struct stat sb;
    node_vol_dir(i, rep_number, vd, sizeof vd);
    return stat(vd, &sb) == 0 ? (unsigned long long)sb.st_ino : 0;
}

/* kvr whole again: rep_n replicas, no learner, the ISR all of them. 1, or 0 after `ms`. */
static int rep_no_learners(const struct rrec *r)
{
    for (int k = 0; k < r->nrep; k++)
        if (r->learner[k])
            return 0;
    return 1;
}

static int rep_wait_whole(int ms)
{
    for (int64_t t0 = now_ms(); now_ms() - t0 < ms; usleep(300000)) {
        check_unexpected_exits();
        struct rrec r;
        uint64_t ver;
        if (rep_rec_get(&r) == 0 && r.nrep == rep_n && !r.moving && rep_no_learners(&r) &&
            rep_isr_mask(&ver) == rep_full_mask())
            return 1;
    }
    return 0;
}

/* a replica of kvr that does not lead it (the leader's own failover is the other nemeses' business): its node. Where the
 * replica set changes, the table is read again first: the cluster moves replicas by itself too (a server that was OUT),
 * and the last sync may have met such a move half way and kept the old members. */
static int rep_follower_pick(void)
{
    if (r4_dynamic)
        rep_sync_members();
    int l = atomic_load(&kv_leader), pick[META_REPLICAS_MAX], np = 0;
    for (int r = 0; r < rep_n; r++)
        if (rep_nodes[r] != l)
            pick[np++] = rep_nodes[r];
    return np ? pick[rnd_range(0, np - 1)] : -1;
}

static int hold_hi(int cap_ms) { return seconds * 200 < 5000 ? 5000 : seconds * 200 > cap_ms ? cap_ms : seconds * 200; }

static int is_rep_node(int node)
{
    for (int r = 0; r < rep_n; r++)
        if (rep_nodes[r] == node)
            return 1;
    return 0;
}

static uint64_t rrec_open_gen(const struct rrec *r, int node)
{
    for (int k = 0; k < r->nrep && k < META_REPLICAS_MAX; k++)
        if (r->node[k] == node)
            return r->open_gen[k];
    return 0;
}

/* kill2: two servers SIGKILLed at once, restarted after 5 to 60 s (less in a short run). A volume may be unavailable
 * meanwhile; once both are back every acknowledged write must be there: the checks of the workload and the end. */
static void nem_kill2(void)
{
    if (r4_dynamic)
        rep_sync_members();
    int a = pick_node(1), b = -1;
    /* The case this nemesis is for: two of kvr's replicas down, so the volume has no quorum and the minority that
     * is left holds acknowledged writes. By chance that is about a third of the rounds, so the first round of a run
     * with kvr and every other one at even odds takes two of its replicas (counted, and required at the end). The
     * metadata group (5 nodes) keeps its majority under any two kills. */
    if (want_rep && (kill2_done == 0 || rnd() % 2 == 0)) {
        int r1 = rnd_range(0, rep_n - 1), r2 = (r1 + rnd_range(1, rep_n - 1)) % rep_n;
        a = rep_nodes[r1];
        b = rep_nodes[r2];
    }
    for (int t = 0; t < 8 && (b < 0 || b == a); t++)
        b = pick_node(0);
    if (b < 0 || b == a)
        b = (a + rnd_range(1, nn - 1)) % nn;
    int hit_rep = want_rep && is_rep_node(a) && is_rep_node(b);
    if (hit_rep)
        kill2_rep++;
    uint64_t ga = 0, gb = 0;
    if (hit_rep) {
        struct rrec pre;
        for (int t = 0; t < 25 && (ga == 0 || gb == 0); t++) {
            check_unexpected_exits();
            if (rep_rec_get(&pre) == 0) {
                ga = rrec_open_gen(&pre, a);
                gb = rrec_open_gen(&pre, b);
            }
            if (ga == 0 || gb == 0)
                usleep(200000);
        }
        if (ga == 0 || gb == 0)
            die(1, "kill2: could not read pre-kill open_gen for kvr replicas %d and %d", a, b);
    }
    pid_t pa, pb;
    node_snap(a, &pa, NULL, NULL);
    node_snap(b, &pb, NULL, NULL);
    int planted = !strcmp(mutant, "nokill2"); /* planted: the second server is not killed */
    signal_child(pa, SIGKILL); /* both signalled before either is reaped: at once */
    if (!planted)
        signal_child(pb, SIGKILL);
    int sa = stop_node(a, SIGKILL), sb = planted ? 0 : stop_node(b, SIGKILL);
    effect_seen = WIFSIGNALED(sa) && WTERMSIG(sa) == SIGKILL && WIFSIGNALED(sb) && WTERMSIG(sb) == SIGKILL;
    ev("kill2: nodes %d and %d", a, b);
    int hi = hold_hi(60000);
    hold_ms(rnd_range(hi < 5000 ? hi : 5000, hi));
    uint64_t ok0 = atomic_load(&kv_ok);
    restart_node(a);
    if (!planted)
        restart_node(b);
    kill2_done++;
    if (hit_rep && !planted) {
        /* Wait for both restarted replicas to record their new open_gen and rejoin a whole ISR before the next round
         * can kill two replicas again: otherwise settle() only checks metadata Raft convergence, and consecutive
         * rounds in a 30 s run can kill kvr back-to-back before failover finishes reopening as writer. */
        int whole = 0;
        int wait_ms = want_classes ? 120000 : 60000;
        for (int64_t t0 = now_ms(); now_ms() - t0 < wait_ms; usleep(200000)) {
            check_unexpected_exits();
            struct rrec post;
            uint64_t ver;
            if (rep_rec_get(&post) == 0 && post.nrep == rep_n && !post.moving && rep_no_learners(&post) &&
                post.leader >= 0 && rrec_open_gen(&post, a) > ga && rrec_open_gen(&post, b) > gb &&
                rep_isr_mask(&ver) == rep_full_mask()) {
                whole = 1;
                break;
            }
        }
        if (!whole)
            die(1, "kill2: kvr did not recover with whole ISR %d s after nodes %d and %d came back", wait_ms / 1000,
                a, b);
        /* Let the writers acknowledge at least one write after recovery before the next round fires. */
        for (int64_t t0 = now_ms(); atomic_load(&kv_run) && atomic_load(&kv_ok) == ok0 && now_ms() - t0 < 3000;
             usleep(50000))
            check_unexpected_exits();
    }
}

/* The shim's answer for node i: its directory (the prefix the commands name) and the delay it is under. 0 or -1. */
static int outage_state(int i, char *pfx, size_t pn, int *slow_ms)
{
    char out[1024], path[PATH_MAX];
    int ms = -1;
    if (outagefs_cmd(nodes[i].octl, "state", out, sizeof out) != 0 ||
        sscanf(out, "%4095s %*s slow=%d", path, &ms) != 2)
        return -1;
    snprintf(pfx, pn, "%s", path);
    *slow_ms = ms;
    return 0;
}

/* slow: one server's data root (its state directory too: the Raft log) slowed by 10, 30 or 100 ms a call for 5 to 30 s
 * through the shim, stacked under crashfs when power runs. The effect is read back from the shim (state: slow=MS). */
static void nem_slow(void)
{
    static const int ms_tab[] = {10, 30, 100};
    int i = pick_node(1), ms = ms_tab[rnd() % 3], cur = -1;
    char pfx[PATH_MAX + 8], line[PATH_MAX + 64], out[512];
    if (outage_state(i, pfx, sizeof pfx, &cur) != 0)
        die(2, "slow: the outagefs shim of node %d does not answer on %s (the server is not under it?)", i, nodes[i].octl);
    ju_fault(i);
    if (strcmp(mutant, "noslow")) { /* noslow: planted, nothing is slowed */
        snprintf(line, sizeof line, "slow %s %d", pfx, ms);
        if (outagefs_cmd(nodes[i].octl, line, out, sizeof out) != 0)
            die(2, "the shim refused '%s': %s", line, out);
    }
    effect_seen = outage_state(i, pfx, sizeof pfx, &cur) == 0 && cur == ms;
    ev("slow: node %d by %d ms a call", i, ms);
    int hi = hold_hi(30000);
    int64_t ts = now_ns();
    hold_ms(rnd_range(hi < 5000 ? hi : 5000, hi));
    if (trace_on) { /* what the writes of the workloads cost meanwhile (JEPSEN_TRACE=1: evidence the shim slows the server) */
        int64_t te = now_ns(), din = 0, dall = 0;
        unsigned nin = 0, nall = 0;
        for (int hi2 = 0; hi2 < nhists; hi2++) {
            struct hist *h = &hists[hi2];
            pthread_mutex_lock(&h->mu);
            for (uint32_t id = 1; id <= h->nw; id++) {
                const struct wr *x = &h->w[id - 1];
                if (x->st != WS_OK || x->end == INT64_MAX)
                    continue;
                dall += x->end - x->begin, nall++;
                if (x->begin >= ts && x->end <= te)
                    din += x->end - x->begin, nin++;
            }
            pthread_mutex_unlock(&h->mu);
        }
        ev("slow: %u acknowledged writes in the window took %.2f ms on average, %u in the run so far %.2f ms", nin,
           nin ? (double)din / nin / 1e6 : 0.0, nall, nall ? (double)dall / nall / 1e6 : 0.0);
    }
    snprintf(line, sizeof line, "heal %s", pfx);
    if (outagefs_cmd(nodes[i].octl, line, out, sizeof out) != 0)
        die(2, "the shim refused '%s': %s", line, out);
    if (outage_state(i, pfx, sizeof pfx, &cur) != 0 || cur != 0)
        die(2, "slow: node %d is still slowed (%d ms) after heal", i, cur);
    slow_done++;
}

/* longdown: a replica of kvr down past repl_retain_s under writes, then back. The log it needs is gone by then: it has
 * to take a snapshot (r4-xferinst), which the logs of the nodes show; kvr must be whole again afterwards. */
static void nem_longdown(void)
{
    int i = rep_follower_pick();
    if (i < 0)
        return;
    unsigned long long ino0 = vdir_ino(i);
    int st = stop_node(i, SIGKILL);
    effect_seen = WIFSIGNALED(st) && WTERMSIG(st) == SIGKILL;
    int retain = retain_eff > 0 ? retain_eff : 3;
    if (strcmp(mutant, "nolongdown")) /* nolongdown: planted, a plain kill (the node is back before its log is gone) */
        hold_ms(retain * 1000 + rnd_range(4000, 10000));
    else
        hold_ms(300);
    restart_node(i);
    longdown_done++;
    if (!rep_wait_whole(120000))
        die(1, "longdown: kvr was not whole again 120 s after node %d came back (a replica that stayed a learner: its log "
               "was gone and no snapshot was taken?)", i);
    unsigned long long ino1 = vdir_ino(i);
    if (ino0 && ino1 && ino0 != ino1) {
        longdown_snaps++;
        ev("longdown: node %d took a snapshot (its v%" PRIu32 " was replaced)", i, rep_number);
    } else
        ev("longdown: node %d caught up without a snapshot (its log was still there)", i);
}

/* does node i's log, from byte `off` on, have a line with both `a` and `b` (b may be NULL)? */
static int log_has_since(int i, long off, const char *a, const char *b)
{
    FILE *f = fopen(nodes[i].log, "r");
    if (!f)
        return 0;
    char line[4096];
    int found = 0;
    if (fseek(f, off, SEEK_SET) == 0)
        while (!found && fgets(line, sizeof line, f))
            found = strstr(line, a) && (!b || strstr(line, b));
    fclose(f);
    return found;
}

static long log_size(int i)
{
    struct stat sb;
    return stat(nodes[i].log, &sb) == 0 ? (long)sb.st_size : 0;
}

/* the replica id of kvr's replica on `node` by the record: 1 and *rid, 0 when the record names no replica there, -1 when
 * no server answered */
static int rep_rid_of(int node, uint64_t *rid)
{
    struct rrec r;
    *rid = 0;
    if (rep_rec_get(&r) != 0)
        return -1;
    for (int k = 0; k < r.nrep && k < META_REPLICAS_MAX; k++)
        if (r.node[k] == node) {
            *rid = r.rid[k];
            return 1;
        }
    return 0;
}

/* rebuild: did the cluster itself take away the replica `rid` whose directory the round removed? A server the record does
 * not name has no volume to refuse and nothing to reset, and one that holds a newer replica was told to make it: neither
 * says anything about a lost directory, so the round is void: counted, never a pass and never a violation. Only a record
 * that was read decides: with no answer (-1) the round goes on and is judged. `made`: the server has a directory of the
 * volume again, which only a newer replica explains, never a record without one. */
static int rebuild_is_void(int i, uint64_t rid, int made)
{
    uint64_t now_rid;
    int in = rep_rid_of(i, &now_rid);
    if (in < 0 || (in == 1 && now_rid == rid) || (in == 0 && made))
        return 0;
    if (in == 0)
        printf("rebuild: void: the cluster moved kvr's replica away from node %d during the round\n", i);
    else
        printf("rebuild: void: the cluster gave node %d a new replica of kvr during the round (rid %" PRIu64 ", was %" PRIu64 ")\n",
               i, now_rid, rid);
    fflush(stdout);
    rebuild_void++;
    atomic_store(&rebuild_excuse_until_ms, now_ms() + 5000); /* as at the end of a whole round */
    return 1;
}

/* --soak-mutant rebuildmoved: the move that makes a round void, between the pick and the stop, where the cluster's own
 * moves came by chance (a server that had been OUT). To any server without a replica; done when the record says so. */
static void rebuild_plant_move(int from)
{
    struct rrec r;
    uint8_t body[16];
    uint64_t rid;
    int to = -1, rc = -1;
    if (rep_rec_get(&r) != 0)
        die(2, "rebuildmoved: no server gave kvr's record");
    for (int i = 0; i < nn && to < 0; i++) {
        int in = 0;
        for (int k = 0; k < r.nrep; k++)
            in |= r.node[k] == i;
        if (!in)
            to = i;
    }
    if (to < 0)
        die(2, "rebuildmoved: every server has a replica of kvr");
    size_t bl = cluster_volume_move_encode(rep_number, atomic_load(&nodes[from].id), atomic_load(&nodes[to].id),
                                           CLUSTER_MOVE_LOG, body);
    for (int64_t t0 = now_ms(); rc != 0 && now_ms() - t0 < 30000; usleep(500000))
        rc = admin_any(CLUSTER_OP_VOLUME_MOVE, body, bl, 20000);
    if (rc != 0)
        die(2, "rebuildmoved: the move from node %d to node %d was refused for 30 s: %s", from, to, cluster_strerror(rc));
    for (int64_t t0 = now_ms(); rep_rid_of(from, &rid) != 0; usleep(300000)) {
        check_unexpected_exits();
        if (now_ms() - t0 > 120000)
            die(2, "rebuildmoved: the move from node %d to node %d did not end in 120 s", from, to);
    }
    printf("rebuildmoved: planted: kvr's replica moved from node %d to node %d\n", from, to);
    fflush(stdout);
}

/* rebuild: a stopped replica's v<N> removed (a lost directory), the server started (it refuses the volume),
 * `replica reset`, and kvr rebuilt by a snapshot. */
static void nem_rebuild(void)
{
    struct rrec settled;
    /* a move in flight is about to change who holds a replica: its end first (as churn waits; 60 s without one: the round is
     * not started, and a round that did nothing is the caller's to judge) */
    for (int64_t t0 = now_ms(); rep_rec_get(&settled) != 0 || settled.nrep != rep_n || settled.moving ||
                                !rep_no_learners(&settled); usleep(300000)) {
        check_unexpected_exits();
        if (now_ms() - t0 > 60000)
            return;
    }
    int i = rep_follower_pick();
    uint64_t rid = 0;
    if (i < 0 || rep_rid_of(i, &rid) != 1)
        return;
    if (!strcmp(soak_mutant, "rebuildmoved") && !rebuild_void)
        rebuild_plant_move(i);
    uint32_t id = atomic_load(&nodes[i].id);
    char vd[PATH_MAX + 64];
    node_vol_dir(i, rep_number, vd, sizeof vd);
    atomic_store(&rebuild_excuse_node, id);
    atomic_store(&rebuild_excuse_vol, rep_number);
    atomic_store(&rebuild_excuse_until_ms, INT64_MAX);
    int st = stop_node(i, SIGKILL);
    effect_seen = WIFSIGNALED(st) && WTERMSIG(st) == SIGKILL;
    rmtree(vd);
    struct stat vsb;
    if (stat(vd, &vsb) == 0) /* the removal failed: the round would be a plain kill */
        die(2, "rebuild: cannot remove %s", vd);
    hold_ms(rnd_range(1500, 3000)); /* the ISR drops it (isr_lag_ms), so the reset may name it */
    long off = log_size(i);
    restart_node(i);
    rebuild_done++;
    /* The server must refuse a volume whose directory is gone, not make an empty one and rejoin (that would be a
     * replica with no history, "rebuilt" by the leader's log alone, the thing the reset exists to avoid). Its line
     * comes when its open gets there (a loaded machine, io_uring setup): a condition wait with a generous bound, never
     * a pause. No v<N> may exist before the reset and the log must not say "made" for it, at any moment of the wait. */
    char made[PATH_MAX + 80]; /* "volume 1 (kvr): made <path>, replica ..." is the open that makes one; the refusal says "not made again" */
    snprintf(made, sizeof made, "): made %s", vd);
    int refused = 0;
    for (int64_t t0 = now_ms(), asked = t0; !refused && now_ms() - t0 < 60000; ) {
        check_unexpected_exits();
        if (stat(vd, &vsb) == 0 || log_has_since(i, off, made, NULL)) {
            if (rebuild_is_void(i, rid, 1))
                return;
            die(1, "rebuild: node %d started with its %s removed and made it again before any `replica reset`", i, vd);
        }
        refused = log_has_since(i, off, vd, NULL);
        if (!refused && now_ms() - asked >= 1000) { /* asks every server: once a second is enough */
            if (rebuild_is_void(i, rid, 0))
                return;
            asked = now_ms();
        }
        if (!refused)
            usleep(100000);
    }
    if (!refused) {
        if (rebuild_is_void(i, rid, 0))
            return;
        die(1, "rebuild: node %d, restarted with %s removed, has no line in its log that names the path and refuses the "
               "volume in 60 s (log %s)", i, vd, nodes[i].log);
    }
    if (stat(vd, &vsb) == 0 || log_has_since(i, off, made, NULL)) {
        if (rebuild_is_void(i, rid, 1))
            return;
        die(1, "rebuild: node %d started with its %s removed and made it again before any `replica reset`", i, vd);
    }
    uint8_t body[16];
    size_t bl = cluster_volume_force_encode(rep_number, id, body); /* RESET's body is VOLUME_FORCE's: volume, node */
    int rc = -1;
    for (int64_t t0 = now_ms(); now_ms() - t0 < 60000; usleep(1000000)) {
        check_unexpected_exits();
        rc = admin_any(CLUSTER_OP_REPLICA_RESET, body, bl, 15000);
        if (rc == 0)
            break;
        uint64_t now_rid;
        if (rep_rid_of(i, &now_rid) == 0 && rebuild_is_void(i, rid, 0)) /* moved away: a new rid is this reset, its answer lost */
            return;
    }
    if (rc != 0)
        die(1, "rebuild: `replica reset` of volume %" PRIu32 " on node %d (member %" PRIu32 ") was refused for 60 s: %s",
            rep_number, i, id, cluster_strerror(rc));
    if (!rep_wait_whole(180000))
        die(1, "rebuild: kvr was not whole again 180 s after the reset of node %d", i);
    atomic_store(&rebuild_excuse_until_ms, now_ms() + 5000); /* the heartbeats that still carry the refusal */
    struct stat sb;
    char repl[PATH_MAX + 80];
    snprintf(repl, sizeof repl, "%s/REPL", vd);
    if (stat(repl, &sb) != 0) {
        uint64_t now_rid;
        if (rep_rid_of(i, &now_rid) == 0 && rebuild_is_void(i, rid, 0)) /* whole again, on another server by now */
            return;
        die(1, "rebuild: node %d has no %s after the reset: the replica was not made again", i, repl);
    }
    rebuild_ok++;
    /* SNAPDONE stays in the directory a snapshot's install swapped in (the replicas that were never rebuilt have none):
     * the log alone would have filled a replica with no SNAPDONE, which the run's end counts */
    char done[PATH_MAX + 80];
    snprintf(done, sizeof done, "%s/SNAPDONE", vd);
    if (stat(done, &sb) == 0 && strcmp(mutant, "nosnapdone")) /* nosnapdone: planted, the install's mark is not seen */
        rebuild_snaps++;
    else
        ev("rebuild: node %d was filled without a snapshot (no %s)", i, done);
}

/* the end of a move: the record settled (3 replicas, no learner: done or cancelled), kvr's replicas as it names them,
 * kvr whole */
static void churn_finish(int from, int to)
{
    int64_t t0 = now_ms();
    for (;; usleep(300000)) {
        check_unexpected_exits();
        struct rrec q;
        if (rep_rec_get(&q) == 0 && q.nrep == rep_n && !q.moving && rep_no_learners(&q))
            break;
        if (now_ms() - t0 > 240000)
            die(1, "churn: the move of kvr from node %d to node %d did not end in 240 s", from, to);
    }
    rep_sync_members();
    if (!rep_wait_whole(120000))
        die(1, "churn: kvr was not whole 120 s after a move");
}

static int churn_landed_check(int to)
{
    if (atomic_load(&kv_leader) != to)
        return 0;
    churn_landed++;
    return 1;
}

enum { CH_ANY, CH_TRANSFER_PREF, CH_TRANSFER_ONLY, CH_MOVE_ONLY };

/* One churn operation on kvr: a planned transfer to an ISR member, or a move of one replica to a node that holds none
 * (--log; one in four is cancelled shortly after). `from_pick` >= 0 forces the node the move takes the copy from.
 * `mode`: CH_ANY (a transfer one time in three), CH_TRANSFER_PREF, CH_TRANSFER_ONLY (-1 when no ISR member can take
 * the lead: no move stands in for it) or CH_MOVE_ONLY (what a crash point of a move needs).
 * Returns 1 when the operation was accepted, 0 when it was refused, -1 when it could not be made. A move is waited for:
 * kvr whole again with 3 replicas. */
static int churn_once(int from_pick, int mode, int wait)
{
    struct rrec r;
    for (int64_t t0 = now_ms(); rep_rec_get(&r) != 0 || r.nrep < rep_n || r.moving || r.leader < 0; usleep(300000))
        if (now_ms() - t0 > 60000)
            die(1, "churn: no settled record of kvr within 60 s (a move that never ended?)");
    int lead = r.leader, cand[MAXN], nc = 0;
    uint8_t body[16];
    size_t bl;
    int rc, accepted = 0;
    if (mode != CH_MOVE_ONLY && (mode != CH_ANY || rnd() % 3 == 0)) {
        for (int k = 0; k < r.nrep; k++)
            if (r.isr_has[k] && !r.learner[k] && r.node[k] >= 0 && r.node[k] != lead)
                cand[nc++] = k;
        if (nc) {
            int k = cand[rnd_range(0, nc - 1)], to = r.node[k];
            bl = cluster_volume_force_encode(rep_number, r.id[k], body);
            rc = admin_any(CLUSTER_OP_VOLUME_TRANSFER, body, bl, 20000);
            ev("churn: transfer of kvr to node %d: %s", to, cluster_strerror(rc));
            if (rc != 0) {
                churn_refused++;
                return 0;
            }
            churn_transfers++;
            for (int64_t t0 = now_ms(); wait && now_ms() - t0 < 30000 && !churn_landed_check(to); usleep(200000))
                check_unexpected_exits();
            return 1;
        }
        if (mode == CH_TRANSFER_ONLY)
            return -1;
    }
    /* a move: from a member (the forced one, or any), to a node that is no replica of kvr */
    int from = -1, to = -1, none[MAXN], nn_free = 0;
    for (int i = 0; i < nn; i++) {
        int in = 0;
        for (int k = 0; k < r.nrep; k++)
            in |= r.node[k] == i;
        if (!in && atomic_load(&nodes[i].id))
            none[nn_free++] = i;
    }
    if (!nn_free)
        return -1;
    to = none[rnd_range(0, nn_free - 1)];
    from = from_pick;
    for (int t = 0; from < 0 && t < 16; t++)
        from = r.node[rnd_range(0, r.nrep - 1)];
    if (from < 0)
        return -1;
    uint32_t fid = atomic_load(&nodes[from].id), tid = atomic_load(&nodes[to].id);
    bl = cluster_volume_move_encode(rep_number, fid, tid, CLUSTER_MOVE_LOG, body);
    rc = admin_any(CLUSTER_OP_VOLUME_MOVE, body, bl, 20000);
    ev("churn: move of kvr from node %d to node %d: %s", from, to, cluster_strerror(rc));
    if (rc != 0) {
        churn_refused++;
        return 0;
    }
    accepted = 1;
    churn_moves++;
    if (wait && rnd() % 4 == 0) { /* cancelled before A is removed, or too late: either way the move ends */
        hold_ms(rnd_range(300, 2000));
        bl = cluster_volume_move_encode(rep_number, fid, tid, CLUSTER_MOVE_LOG | CLUSTER_MOVE_CANCEL, body);
        rc = admin_any(CLUSTER_OP_VOLUME_MOVE, body, bl, 20000);
        ev("churn: cancel of the move: %s", cluster_strerror(rc));
        churn_cancels += rc == 0;
    }
    if (wait) {
        /* Wait briefly for the proposed REPLICA_ADD to apply in Raft before polling for completion;
         * otherwise churn_finish() can see the pre-move record and return before the move starts. */
        struct rrec q;
        for (int64_t tw = now_ms(); now_ms() - tw < 5000; usleep(100000)) {
            check_unexpected_exits();
            if (rep_rec_get(&q) == 0 && (q.set_version > r.set_version || q.moving || q.nrep != rep_n))
                break;
        }
        churn_finish(from, to);
    }
    return accepted;
}

static void nem_churn(void)
{
    /* an operation the server refuses at a moment (a target still catching up) is tried again for 20 s; one that is
     * refused all that time, with kvr settled, is a round that did nothing and fails the run like any idle nemesis */
    int acc = 0;
    for (int64_t t0 = now_ms(); acc <= 0 && now_ms() - t0 < 20000; ) {
        acc = churn_once(-1, CH_ANY, 1);
        if (acc <= 0)
            hold_ms(1000);
    }
    effect_seen = acc > 0;
}

/* An R4 crash point as the run's terminal point (server/crashpt.h names it; cps[].r4kind says which operation passes
 * it): every node is armed at its first start behind the trigger file, and the run does what makes the point happen once
 * the trigger exists: 'S' (a snapshot's receiver: snap-received, snap-swapped) a replica of kvr down past the caps and
 * back, 'T' (transfer-ready) a planned transfer, 'M' (a move: move-added, move-shrunk, set-removed) a move. A node that
 * ends there (status 99) is restarted and the operation finishes: kvr must be whole after it. */
static void nem_terminal_r4(void)
{
    const char *nm = cps[term_cp].name;
    char kind = cps[term_cp].r4kind;
    int win = cps[term_cp].window_ms, victim = -1, accepted = 1;
    if (kind == 'S') {
        for (int64_t tv = now_ms(); (victim = rep_follower_pick()) < 0 && now_ms() - tv < 30000; )
            hold_ms(500);
        if (victim < 0)
            die(2, "%s: no replica of kvr to take down in 30 s", nm);
        stop_node(victim, SIGKILL);
        hold_ms((retain_eff > 0 ? retain_eff : 3) * 1000 + rnd_range(4000, 10000));
    }
    int fd = open(term_trigger, O_WRONLY | O_CREAT | O_CLOEXEC, 0644);
    if (fd < 0)
        die(2, "create %s: %s", term_trigger, strerror(errno));
    close(fd);
    if (kind == 'S') {
        if (victim >= 0)
            restart_node(victim);
    } else {
        /* the operation the point belongs to, tried for 30 s with the trigger there (a target that is not ready, a
         * refusal at the moment): one that could not be made at all is the harness's, never a point that did not fire */
        accepted = 0;
        for (int64_t ta = now_ms(); accepted <= 0 && now_ms() - ta < 30000; ) {
            accepted = churn_once(strstr(nm, "set-removed") ? rep_follower_pick() : -1,
                                  kind == 'T' ? CH_TRANSFER_ONLY : CH_MOVE_ONLY, 0);
            if (accepted <= 0)
                hold_ms(1000);
        }
        if (accepted < 0)
            die(2, "%s: no %s could be made in 30 s (no ISR member to take the lead, no free node or member)", nm,
                kind == 'T' ? "transfer" : "move");
    }
    int ended[MAXN] = {0}, nend = 0;
    int64_t t0 = now_ms(), first = -1;
    for (;;) {
        for (int i = 0; i < nn; i++) {
            pid_t pid;
            node_snap(i, &pid, NULL, NULL);
            if (pid <= 0 || ended[i])
                continue;
            int st = await_exit(i, 0);
            if (st == -1)
                continue;
            if (!(WIFEXITED(st) && WEXITSTATUS(st) == CRASH_EXIT_STATUS))
                die(1, "node %d ended with status 0x%x with %s triggered, not at the point (log %s)", i, st, nm,
                    nodes[i].log);
            ended[i] = 1;
            nend++;
            if (first < 0) {
                first = now_ms();
                unlink(term_trigger); /* before the next node passes the point */
            }
        }
        if ((first >= 0 && now_ms() - first >= 1000) || now_ms() - t0 >= win)
            break;
        usleep(20000);
    }
    if (first < 0) {
        unlink(term_trigger);
        cp_unfired++;
        snprintf(unfired_msg, sizeof unfired_msg, "the armed crash point %s never fired within %d ms of its trigger (%s)", nm,
                 win, accepted ? "the operation was accepted" : "the operation was refused");
    } else {
        cp_hits += (unsigned)nend;
        cp_hits_serving += (unsigned)nend;
        term_fired = 1;
        printf("jepsen-cluster: terminal crash point %s: %d node(s) ended there\n", nm, nend);
    }
    effect_seen = 1;
    term_done = 1;
    hold_ms(rnd_range(200, 800));
    for (int i = 0; i < nn; i++)
        if (ended[i])
            restart_node(i);
    if (kind == 'S') {
        if (!rep_wait_whole(180000))
            die(1, "%s: kvr was not whole 180 s after the replica came back", nm);
    } else
        churn_finish(-1, -1);
}

static void nem_midcommit(void)
{
    int pick;
    if (!strcmp(mutant, "unfired")) {
        pick = 0; /* wal-before-send: nobody has placed it, so it can never fire */
        while (strcmp(cps[pick].name, "wal-before-send"))
            pick++;
    } else {
        int placed[NCPS], np = 0;
        for (int k = 0; k < NCPS; k++)
            if (cps[k].placed && !cps[k].leader)
                placed[np++] = k;
        pick = placed[rnd_range(0, np - 1)];
    }
    int i = pick_node(1);
    char spec[96];
    snprintf(spec, sizeof spec, "%s:1", cps[pick].name);
    stop_node(i, SIGKILL);
    int st = 0, up = start_node(i, spec, &st);
    if (up == 1) {
        if (WIFEXITED(st) && WEXITSTATUS(st) == CRASH_EXIT_STATUS) {
            cp_hits++;
            effect_seen = 1;
        } else
            die(1, "node %d ended with status 0x%x at its start with %s armed, not at the point (log %s)", i, st, spec,
                nodes[i].log);
    } else {
        int win = !strcmp(mutant, "unfired") ? 4000 : cps[pick].window_ms;
        st = await_exit(i, win);
        if (st == -1) {
            cp_unfired++;
            effect_seen = 1; /* the node was killed and restarted; the unfired point fails the run at the end */
            snprintf(unfired_msg, sizeof unfired_msg, "the armed crash point %s never fired on node %d within %d ms", spec, i,
                     win);
            stop_node(i, SIGKILL);
        } else if (WIFEXITED(st) && WEXITSTATUS(st) == CRASH_EXIT_STATUS) {
            cp_hits++;
            cp_hits_serving++;
            effect_seen = 1;
        } else
            die(1, "node %d ended with status 0x%x with %s armed, not at the point (log %s)", i, st, spec, nodes[i].log);
    }
    hold_ms(rnd_range(200, 800));
    restart_node(i);
}

/* The terminal crash point (kv, classes, midcommit): every node runs with TSDB_CRASH_AT=<point>:1@<trigger> until then;
 * past the middle of the run the trigger file is made. A leader point (cps[].leader 1): kvr's leader must end there
 * within the window. A failover point (2): kvr's leader is then cut from every other node, which makes the group move
 * the volume (the replicas are fenced and one is promoted), and one of kvr's nodes must end there: a replica that saved
 * the fence, the promoted one, or the old leader, deposed once the cut heals (after 10 s, or as soon as a node ended
 * there). Several nodes may end at the point at once (both replicas save a fence): every one that ends within a second
 * of the first is counted, and any other way to end is a failure. The trigger goes before anything is restarted, so
 * the node that leads next (and was armed at its first start) does not end at the same point; then the cut heals and
 * the nodes come back, and the run goes on with the volume led wherever the group put it. */
static void nem_terminal(void)
{
    if (cps[term_cp].r4kind) {
        nem_terminal_r4();
        return;
    }
    int L = atomic_load(&kv_leader), fo = cps[term_cp].leader == 2, win = cps[term_cp].window_ms;
    /* a leader promoted shortly before decides no switch until the members' log start passes its attach, up to
     * CLASSES_RETAIN_S later (CLS_DEFER; r3e-fix16: 2 of 13 runs fired 28 and 34 s after the trigger) */
    if (want_classes && !strcmp(cps[term_cp].name, "class-switch"))
        win += cls_defer_s * 1000;
    if (fo) {
        /* a failover needs another ISR member to promote: a leader that is the ISR alone (the others not yet back
         * after the faults before) is only cut, and the point never fires (seed 12103 epoll). Also wait for at least
         * one acknowledged write on the current leader with the full ISR so we never cut a leader that just restarted,
         * resigned its old epoch, and is already a replica (which would skip demote() and depose-before-reopen). */
        int64_t tw = now_ms();
        uint64_t ver, ok0 = 0;
        int m = 0, ok_l = -1;
        for (;;) {
            m = rep_isr_mask(&ver);
            int cur_l = atomic_load(&kv_leader);
            if (m == rep_full_mask() && cur_l >= 0) {
                if (!want_rep || !atomic_load(&kv_run))
                    break;
                if (ok_l != cur_l) {
                    ok_l = cur_l;
                    ok0 = atomic_load(&kv_ok);
                } else if (atomic_load(&kv_ok) > ok0) {
                    break;
                }
            } else {
                ok_l = -1;
            }
            if (now_ms() - tw >= 60000)
                break;
            usleep(200000);
        }
        if (m != rep_full_mask())
            fprintf(stderr, "jepsen-cluster: the ISR of kvr is not whole (mask %d) 60 s before the failover point %s\n", m,
                    cps[term_cp].name);
        ev("ISR of kvr mask %d before the failover point (%lld ms)", m, (long long)(now_ms() - tw));
        L = atomic_load(&kv_leader);
    }
    int fd = open(term_trigger, O_WRONLY | O_CREAT | O_CLOEXEC, 0644);
    if (fd < 0)
        die(2, "create %s: %s", term_trigger, strerror(errno));
    close(fd);
    if (fo) {
        for (int j = 0; j < nn; j++)
            if (j != L)
                net_cut(L, j, 1);
        net_cut_done();
    }
    int ended[MAXN] = {0}, nend = 0, healed = !fo, kill_n = -1;
    int64_t t0 = now_ms(), first = -1;
    for (;;) {
        L = atomic_load(&kv_leader);
        /* Poll every replica of kvr: leadership may have moved since the prior midcommit round (or move while we wait),
         * and leader-only / replica-only crash points are only reachable on the member playing that role. */
        for (int r = 0; r < rep_n; r++) {
            int i = rep_nodes[r];
            pid_t pid;
            node_snap(i, &pid, NULL, NULL);
            if (pid <= 0 || ended[i])
                continue;
            int st = await_exit(i, 0);
            if (st == -1)
                continue;
            if (!(WIFEXITED(st) && WEXITSTATUS(st) == CRASH_EXIT_STATUS))
                die(1, "node %d (%s of kvr) ended with status 0x%x with %s triggered, not at the point (log %s)", i,
                    i == L ? "the leader" : "a replica", st, cps[term_cp].name, nodes[i].log);
            ended[i] = 1;
            nend++;
            if (first < 0) {
                first = now_ms();
                unlink(term_trigger); /* before the next leader passes the point */
            }
        }
        if (fo && !healed && (first >= 0 || now_ms() - t0 >= 10000)) {
            net_heal();
            healed = 1;
        }
        if ((first >= 0 && now_ms() - first >= 1000) || now_ms() - t0 >= win)
            break;
        usleep(20000);
    }
    if (!healed)
        net_heal();
    L = atomic_load(&kv_leader);
    if (first < 0) {
        unlink(term_trigger);
        cp_unfired++;
        snprintf(unfired_msg, sizeof unfired_msg, "the armed crash point %s never fired on %s within %d ms of its "
                 "trigger", cps[term_cp].name, fo ? "any node of kvr (its leader cut from the others)" :
                 "kvr's leader", win);
        if (!fo && L >= 0 && L < nn) {
            kill_n = L;
            stop_node(kill_n, SIGKILL);
        }
    } else {
        cp_hits += (unsigned)nend;
        cp_hits_serving += (unsigned)nend;
        term_fired = 1;
        printf("jepsen-cluster: terminal crash point %s: %d node(s) ended there, %s%s\n", cps[term_cp].name, nend,
               ((L >= 0 && L < nn && ended[L]) || (!fo && cps[term_cp].leader == 1)) ? "the leader" : "not the leader",
               fo ? " (failover)" : "");
    }
    effect_seen = 1;
    term_done = 1;
    hold_ms(rnd_range(200, 800));
    for (int i = 0; i < nn; i++)
        if (ended[i] || (first < 0 && !fo && i == kill_n))
            restart_node(i);
}

/* The end checks of R4 (kvr, before the nodes are stopped): the replicas are those of the final record, none of them is
 * a learner, and nothing a snapshot, a swap or a removed replica leaves behind is still on any node: v<N>.snap,
 * v<N>.old, v<N>.removed-<rid> (its background delete ran; v<N>.lost-<rid> is never deleted by design) and snap_* (the
 * source's makes), in a node's directory or in v<N>. Returns the failures. */
static int rep_final_check(void)
{
    struct rrec r;
    int bad = 0;
    if (rep_rec_get(&r) != 0) {
        fprintf(stderr, "jepsen-cluster: FAIL: no node answered with kvr's record at the end\n");
        return 1;
    }
    for (int k = 0; k < r.nrep; k++)
        if (r.learner[k]) {
            fprintf(stderr, "jepsen-cluster: FAIL: the replica on node %d is still a learner of kvr at the end\n", r.node[k]);
            bad++;
        }
    if (r.nrep != rep_n) {
        fprintf(stderr, "jepsen-cluster: FAIL: kvr has %d replicas at the end, not %d\n", r.nrep, rep_n);
        bad++;
    }
    if (!bad && r4_dynamic)
        rep_sync_members(); /* the replicas to compare: the final record's */
    return bad;
}

static int r4_leftover_name(const char *nm)
{
    if (!strncmp(nm, "snap_", 5))
        return 1;
    if (nm[0] != 'v' || nm[1] < '0' || nm[1] > '9')
        return 0;
    const char *p = nm + 1;
    while (*p >= '0' && *p <= '9')
        p++;
    return !strcmp(p, ".snap") || !strcmp(p, ".old") || !strncmp(p, ".removed-", 9);
}

/* "v<digits>" exactly: a volume's directory */
static int r4_is_vdir(const char *nm)
{
    if (nm[0] != 'v' || nm[1] < '0' || nm[1] > '9')
        return 0;
    const char *p = nm + 1;
    while (*p >= '0' && *p <= '9')
        p++;
    return !*p;
}

/* leftovers in one directory; 1 + the number of the v<N> directories inside it, which the caller scans in turn */
static int r4_scan_dir(const char *where, int node, int say, int depth)
{
    DIR *d = opendir(where);
    if (!d)
        return 0;
    int bad = 0;
    struct dirent *e;
    while ((e = readdir(d))) {
        if (r4_leftover_name(e->d_name)) {
            if (say)
                fprintf(stderr, "jepsen-cluster: FAIL: %s/%s is left on node %d\n", where, e->d_name, node);
            bad++;
        } else if (depth == 0 && r4_is_vdir(e->d_name)) { /* every replicated volume, not kvr's only */
            char sub[PATH_MAX + 300];
            snprintf(sub, sizeof sub, "%s/%s", where, e->d_name);
            bad += r4_scan_dir(sub, node, say, 1);
        }
    }
    closedir(d);
    return bad;
}

static int r4_leftovers_once(int say)
{
    int bad = 0;
    for (int i = 0; i < nn; i++) {
        if (nodes[i].dead_for_good)
            continue;
        bad += r4_scan_dir(nodes[i].dir, i, say, 0);
        for (int d = 0; d < nodes[i].ndisks; d++)
            bad += r4_scan_dir(nodes[i].disks[d].path, i, say, 0);
    }
    return bad;
}

/* The move's own check under churn (design-cluster.md 3.2): every node's <state>/voltrace (TSDB_CLUSTER_TEST vol_trace=1,
 * a line per applied record that changed kvr's set, epoch, leader or ISR) is followed in index order. While a move from
 * A to B is in flight (B in the set with `replaces` A), A may leave the ISR only after B joined it, and the ISR it leaves
 * behind has at least as many members as the ISR had in the last record before B joined: a move never lowers the number
 * of in-sync copies. Nothing is lost when A goes early with no fault around (moveshrinkfirst under churn alone acknowledged
 * every write and compared equal), so the record is what shows it. A node's trace may skip records (a snapshot it
 * installed): a jump across B's join counts as joined first, so a gap can hide a violation, never invent one. Only the
 * move's own shrink is judged: a record whose basis (epoch, ISR version) kvr's leader asked for as a leave of A (the
 * "req" lines its driver traces with the core's reason, repld.c trace_isr_req); A going for lag (drop) is counted, not
 * judged (review F3: a slow A under load is no move's decision). Judged only when churn is the run's one nemesis. */
struct vtr {
    uint64_t index, epoch, isrv;
    uint32_t nisr, isr[META_REPLICAS_MAX + 2], nrep, rep[META_REPLICAS_MAX + 2], repl[META_REPLICAS_MAX + 2];
};

static int vtr_has(const uint32_t *a, uint32_t n, uint32_t x)
{
    for (uint32_t k = 0; k < n; k++)
        if (a[k] == x)
            return 1;
    return 0;
}

static int vtr_list(const char *p, uint32_t *out, uint32_t *rpl, uint32_t max)
{
    uint32_t n = 0;
    while (*p && *p != ' ' && *p != '\n' && n < max) {
        char *e;
        unsigned long v = strtoul(p, &e, 10);
        if (e == p)
            break;
        out[n] = (uint32_t)v;
        if (rpl)
            rpl[n] = 0;
        p = e;
        if (*p == ':' && p[1] == 'L')
            p += 2;
        if (*p == '<') {
            v = strtoul(p + 1, &e, 10);
            if (rpl)
                rpl[n] = (uint32_t)v;
            p = e;
        }
        n++;
        if (*p == ',')
            p++;
    }
    return (int)n;
}

static int vtr_parse(const char *ln, struct vtr *t)
{
    unsigned long long ix;
    unsigned v;
    if (sscanf(ln, "%llu v%u ", &ix, &v) != 2 || v != rep_number)
        return 0;
    const char *i = strstr(ln, " isr "), *r = strstr(ln, " rep "), *e = strstr(ln, " epoch "),
               *iv = strstr(ln, " isrv ");
    if (!i || !r || !e || !iv)
        return 0;
    t->index = ix;
    t->epoch = strtoull(e + 7, NULL, 10);
    t->isrv = strtoull(iv + 6, NULL, 10);
    t->nisr = (uint32_t)vtr_list(i + 5, t->isr, NULL, META_REPLICAS_MAX + 2);
    t->nrep = (uint32_t)vtr_list(r + 5, t->rep, t->repl, META_REPLICAS_MAX + 2);
    return 1;
}

static unsigned mvtr_moves, mvtr_leaves, mvtr_lag;

/* kvr's leader asked for an ISR without `a` as a move's leave at the basis (epoch, isrv): a "req" line of any node */
static int vtr_leave_asked(uint32_t a, uint64_t epoch, uint64_t isrv)
{
    int hit = 0;
    for (int i = 0; i < nn && !hit; i++) {
        char p[PATH_MAX + 48], ln[1100];
        snprintf(p, sizeof p, "%s/state/voltrace", nodes[i].dir);
        FILE *f = fopen(p, "r");
        while (f && !hit && fgets(ln, sizeof ln, f)) {
            unsigned long long e, iv;
            unsigned v;
            char why[16];
            int off = 0;
            if (sscanf(ln, "req v%u epoch %llu isrv %llu why %15s isr %n", &v, &e, &iv, why, &off) != 4 || !off ||
                v != rep_number || e != epoch || iv != isrv || strcmp(why, "leave"))
                continue;
            uint32_t isr[META_REPLICAS_MAX + 2];
            int n = vtr_list(ln + off, isr, NULL, META_REPLICAS_MAX + 2);
            hit = !vtr_has(isr, (uint32_t)n, a);
        }
        if (f)
            fclose(f);
    }
    return hit;
}

static int r4_move_trace_check(void)
{
    if (nemeses != N_CHURN) {
        printf("r4: move trace not judged (nemeses besides churn: a fault takes a replica out of the ISR)\n");
        return 0;
    }
    int bad = 0;
    for (int i = 0; i < nn; i++) {
        char p[PATH_MAX + 48];
        snprintf(p, sizeof p, "%s/state/voltrace", nodes[i].dir);
        FILE *f = fopen(p, "r");
        if (!f)
            continue;
        struct {
            uint32_t a, b, min;
            int joined, live;
        } mv[8];
        int nmv = 0, have_prev = 0;
        unsigned moves = 0, leaves = 0, lag = 0;
        struct vtr t, prev;
        char ln[1100];
        while (fgets(ln, sizeof ln, f)) {
            if (!vtr_parse(ln, &t) || (have_prev && t.index <= prev.index))
                continue;
            for (int m = 0; m < nmv; m++)
                mv[m].live = 0;
            for (uint32_t k = 0; k < t.nrep; k++) {
                if (!t.repl[k])
                    continue;
                int m = 0;
                while (m < nmv && !(mv[m].a == t.repl[k] && mv[m].b == t.rep[k]))
                    m++;
                if (m == nmv) {
                    if (nmv == 8)
                        continue;
                    memset(&mv[nmv], 0, sizeof mv[0]);
                    mv[nmv].a = t.repl[k], mv[nmv].b = t.rep[k];
                    nmv++;
                    moves++;
                }
                mv[m].live = 1;
                if (vtr_has(t.isr, t.nisr, mv[m].b))
                    mv[m].joined = 1;
                else if (!mv[m].joined)
                    mv[m].min = t.nisr;
            }
            for (int m = 0; m < nmv; m++) {
                if (!mv[m].live || !have_prev || !vtr_has(prev.isr, prev.nisr, mv[m].a) || vtr_has(t.isr, t.nisr, mv[m].a))
                    continue;
                if (!vtr_leave_asked(mv[m].a, prev.epoch, prev.isrv)) {
                    lag++; /* A went for lag: not the move's shrink */
                    continue;
                }
                leaves++;
                if (!mv[m].joined) {
                    fprintf(stderr, "jepsen-cluster: node %d: 1 violation(s): kvr's move from member %" PRIu32 " to %"
                            PRIu32 ": %" PRIu32 " left the ISR at entry %" PRIu64 " before %" PRIu32 " joined it (ISR of %"
                            PRIu32 ")\n", i, mv[m].a, mv[m].b, mv[m].a, t.index, mv[m].b, t.nisr);
                    bad++;
                } else if (t.nisr < mv[m].min) {
                    fprintf(stderr, "jepsen-cluster: node %d: 1 violation(s): kvr's move from member %" PRIu32 " to %"
                            PRIu32 ": %" PRIu32 " left the ISR at entry %" PRIu64 " with %" PRIu32 " members left, fewer "
                            "than the %" PRIu32 " before %" PRIu32 " joined\n", i, mv[m].a, mv[m].b, mv[m].a, t.index,
                            t.nisr, mv[m].min, mv[m].b);
                    bad++;
                }
            }
            for (int m = 0; m < nmv; ) /* a move that left the set ended (done or cancelled) */
                if (!mv[m].live)
                    mv[m] = mv[--nmv];
                else
                    m++;
            prev = t;
            have_prev = 1;
        }
        fclose(f);
        if (moves > mvtr_moves)
            mvtr_moves = moves, mvtr_leaves = leaves, mvtr_lag = lag;
    }
    printf("r4: move trace: %u moves followed, %u shrinks of the moved-from member judged, %u for lag not judged, %d "
           "violation(s)\n", mvtr_moves, mvtr_leaves, mvtr_lag, bad);
    return bad;
}

static int r4_leftovers_check(void)
{
    char pd[PATH_MAX + 96];
    if (!strcmp(mutant, "plant-snap-left")) { /* planted: a snapshot directory nobody removed */
        snprintf(pd, sizeof pd, "%s/v%" PRIu32 ".snap", nodes[0].dir, rep_number);
        mkdir(pd, 0755);
    }
    if (!strcmp(mutant, "plant-removed-left")) { /* planted: a removed replica's directory nobody deleted */
        snprintf(pd, sizeof pd, "%s/v%" PRIu32 ".removed-77", nodes[1].dir, rep_number);
        mkdir(pd, 0755);
    }
    int64_t t0 = now_ms();
    while (r4_leftovers_once(0) && now_ms() - t0 < 30000) /* the background delete and the sweeps take their time */
        usleep(500000);
    return r4_leftovers_once(1);
}

#include "cluster_ec.h"
#include "cluster_r9.h"
#include "cluster_r13.h"
#include "cluster_r10.h"
static void nem_partition(void);
#include "cluster_upgrade.h"
#include "cluster_backup.h"
#include "cluster_clockjump.h"

/* ---- RDMA metrics probe and rdma-qperr nemesis (design-rdma.md §8, rd-hw) */

struct rdma_mstat {
    uint64_t up_rdma, up_tcp, qp_errors, credit_stalls, rnr_retries;
    uint64_t fb_qperr, fb_backoff, fb_pool, fb_other;
};
static uint64_t rdma_max_up_links;
static unsigned rdma_qperr_fired, rdma_backoff_rounds, rdma_pool_leaks;

static int rdma_tracking(void)
{
    return (opt_peer_rdma && strcmp(opt_peer_rdma, "off") != 0) || (nemeses & N_RDMA_QPERR) != 0;
}

static int rdma_poll_node(pid_t pid, int port, struct rdma_mstat *out)
{
    memset(out, 0, sizeof *out);
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0)
        return -1;
    struct timeval tv = {1, 0};
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
    setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof tv);
    struct sockaddr_in a = {.sin_family = AF_INET, .sin_port = htons((uint16_t)port)};
    a.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    static const char rq[] = "GET /metrics HTTP/1.0\r\n\r\n";
    if (connect(fd, (struct sockaddr *)&a, sizeof a) != 0 || !th_owns_port(pid, port)) {
        close(fd);
        return -1;
    }
    for (size_t off = 0; off < sizeof rq - 1;) {
        ssize_t w = write(fd, rq + off, sizeof rq - 1 - off);
        if (w < 0) {
            if (errno == EINTR)
                continue;
            close(fd);
            return -1;
        }
        off += (size_t)w;
    }
    char chunk[4096], line[512];
    size_t ln = 0;
    int skipping = 0, got = 0, eof = 0;
    for (;;) {
        ssize_t r = read(fd, chunk, sizeof chunk);
        if (r < 0) {
            if (errno == EINTR)
                continue;
            break;
        }
        if (r == 0) {
            eof = 1;
            break;
        }
        got = 1;
        for (ssize_t k = 0; k < r; k++) {
            if (chunk[k] != '\n') {
                if (ln + 1 < sizeof line)
                    line[ln++] = chunk[k];
                else
                    skipping = 1;
                continue;
            }
            line[ln] = 0;
            if (!skipping) {
                const char *sp = strrchr(line, ' ');
                uint64_t v = sp ? strtoull(sp + 1, NULL, 10) : 0;
                if (!strncmp(line, "tsdb_peer_links_transport{", 26)) {
                    if (strstr(line, "transport=\"rdma\""))
                        out->up_rdma += v;
                    else if (strstr(line, "transport=\"tcp\""))
                        out->up_tcp += v;
                } else if (!strncmp(line, "tsdb_peer_rdma_qp_errors_total ", 31)) {
                    out->qp_errors += v;
                } else if (!strncmp(line, "tsdb_peer_rdma_credit_stalls_total ", 35)) {
                    out->credit_stalls += v;
                } else if (!strncmp(line, "tsdb_peer_rdma_rnr_retries_total ", 33)) {
                    out->rnr_retries += v;
                } else if (!strncmp(line, "tsdb_peer_rdma_fallbacks_total{", 31)) {
                    if (strstr(line, "reason=\"qp_error\""))
                        out->fb_qperr += v;
                    else if (strstr(line, "reason=\"backoff\""))
                        out->fb_backoff += v;
                    else if (strstr(line, "reason=\"pool\""))
                        out->fb_pool += v;
                    else
                        out->fb_other += v;
                }
            }
            ln = 0;
            skipping = 0;
        }
    }
    close(fd);
    return (got && eof) ? 0 : -1;
}

static void rdma_sample_all(struct rdma_mstat *sum)
{
    memset(sum, 0, sizeof *sum);
    for (int i = 0; i < nn; i++) {
        pthread_mutex_lock(&tbl_mu);
        pid_t pid = nodes[i].pid;
        int mport = nodes[i].mport;
        int paused = nodes[i].paused;
        pthread_mutex_unlock(&tbl_mu);
        if (pid <= 0 || paused || mport <= 0)
            continue;
        struct rdma_mstat m;
        if (rdma_poll_node(pid, mport, &m) == 0) {
            sum->up_rdma += m.up_rdma;
            sum->up_tcp += m.up_tcp;
            sum->qp_errors += m.qp_errors;
            sum->credit_stalls += m.credit_stalls;
            sum->rnr_retries += m.rnr_retries;
            sum->fb_qperr += m.fb_qperr;
            sum->fb_backoff += m.fb_backoff;
            sum->fb_pool += m.fb_pool;
            sum->fb_other += m.fb_other;
        }
    }
    if (sum->up_rdma > rdma_max_up_links)
        rdma_max_up_links = sum->up_rdma;
}

static void nem_rdma_qperr(void)
{
    struct rdma_mstat st;
    rdma_sample_all(&st);
    /* Under --peer-rdma auto, if every RDMA link is already in TCP backoff, record the backoff round immediately. */
    if (st.up_rdma == 0 && rdma_qperr_fired >= 3 && st.fb_backoff > 0) {
        rdma_backoff_rounds++;
        effect_seen = 1;
        hold_ms(rnd_range(800, 1500));
        return;
    }
    /* Probe kvr's active replica nodes first (rotated), then any remaining nodes, with a hard total time cap well
     * below per_round (10 s) so backoff rounds on larger clusters never trip the idle-nemesis floor. */
    int order[MAXN], norder = 0;
    int seen[MAXN] = {0};
    int start = pick_node(1);
    if (start >= 0 && start < nn) {
        order[norder++] = start;
        seen[start] = 1;
    }
    if (want_rep && rep_n > 0) {
        int r0 = (int)(rnd() % (uint64_t)rep_n);
        for (int k = 0; k < rep_n; k++) {
            int idx = rep_nodes[(r0 + k) % rep_n];
            if (idx >= 0 && idx < nn && !seen[idx]) {
                order[norder++] = idx;
                seen[idx] = 1;
            }
        }
    }
    for (int off = 0; off < nn; off++) {
        int i = (start + off) % nn;
        if (!seen[i]) {
            order[norder++] = i;
            seen[i] = 1;
        }
    }
    int in_backoff = rdma_qperr_fired >= 3 && st.fb_backoff > 0;
    int64_t total_ms = in_backoff ? 1500 : 3500;
    int64_t per_node_ms = in_backoff ? 500 : 1000;
    int64_t deadline = now_ms() + total_ms;
    for (int p = 0; p < norder; p++) {
        int64_t rem = deadline - now_ms();
        if (rem <= 0)
            break;
        int i = order[p];
        pthread_mutex_lock(&tbl_mu);
        pid_t pid = nodes[i].pid;
        int paused = nodes[i].paused;
        pthread_mutex_unlock(&tbl_mu);
        if (pid <= 0 || paused)
            continue;
        char trig[PATH_MAX + 64];
        snprintf(trig, sizeof trig, "%s/rdma_qperr", nodes[i].dir);
        int fd = open(trig, O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
        if (fd < 0)
            continue;
        close(fd);
        int64_t wait_ms = rem < per_node_ms ? rem : per_node_ms;
        int64_t t0 = now_ms();
        while (access(trig, F_OK) == 0 && now_ms() - t0 < wait_ms) {
            check_unexpected_exits();
            usleep(25000);
        }
        if (access(trig, F_OK) != 0 || (unlink(trig) != 0 && errno == ENOENT)) {
            rdma_qperr_fired++;
            effect_seen = 1;
            ev("node %d: rdma-qperr fired (%u total)", i, rdma_qperr_fired);
            hold_ms(rnd_range(300, 1200));
            return;
        }
    }
    /* Under --peer-rdma auto, after 3 QP errors within 60 s links enter TCP backoff as designed: verify backoff. */
    rdma_sample_all(&st);
    if (rdma_qperr_fired >= 3 && st.fb_backoff > 0) {
        rdma_backoff_rounds++;
        effect_seen = 1;
        hold_ms(rnd_range(800, 1500));
    }
}

static unsigned rdma_check_logs_for_leaks(void)
{
    unsigned leaks = 0;
    for (int i = 0; i < nn; i++) {
        FILE *f = fopen(nodes[i].log, "r");
        if (!f)
            continue;
        char ln[512];
        while (fgets(ln, sizeof ln, f))
            if (strstr(ln, "stay out of the pool") || strstr(ln, "the pool closed with ")) {
                fprintf(stderr, "jepsen-cluster: FAIL: node %d RDMA pool leak/drain timeout: %s", i, ln);
                leaks++;
            }
        fclose(f);
    }
    return leaks;
}

static unsigned leader_cuts, leader_replaced, delays_applied;

static void nem_partition(void)
{
    int l = atomic_load(&last_leader);
    if (l < 0 || l >= nn)
        l = rnd_range(0, nn - 1);
    /* the planted no-op needs traffic that a cut stops: the leader's links carry it every heartbeat */
    int shape = !strcmp(mutant, "noop-partition") ? rnd_range(1, 2) : !strcmp(mutant, "nodelay") ? 5 : rnd_range(0, 5);
    uint32_t n_obs0 = atomic_load(&nobs); /* shape 1: the cut leader must be replaced by a leader of the others */
    ju_fault(-1);
    uint32_t l_id = atomic_load(&nodes[l].id);
    int perm[MAXN];
    for (int i = 0; i < nn; i++)
        perm[i] = i;
    for (int i = nn - 1; i > 0; i--) {
        int j = (int)(rnd() % (uint64_t)(i + 1)), t = perm[i];
        perm[i] = perm[j];
        perm[j] = t;
    }
    switch (shape) {
    case 0: { /* random halves: a minority of 1..nn/2 nodes cut from the rest */
        int m = rnd_range(1, nn / 2);
        for (int a = 0; a < m; a++)
            for (int b = m; b < nn; b++)
                net_cut(perm[a], perm[b], 1);
        break;
    }
    case 1: /* the leader cut from every other node (a leader and its replicas) */
        leader_cuts++;
        for (int j = 0; j < nn; j++)
            if (j != l)
                net_cut(l, j, 1);
        break;
    case 2: { /* a node cut from the Raft leader only (the volume leader of r3d: for now any node) */
        int x = perm[0] == l ? perm[1] : perm[0];
        net_cut(l, x, 1);
        break;
    }
    case 3: { /* a bridge: two sides that reach each other only through one node */
        int br = perm[0], half = rnd_range(1, (nn - 1) / 2);
        for (int a = 1; a <= half; a++)
            for (int b = half + 1; b < nn; b++)
                net_cut(perm[a], perm[b], 1);
        (void)br;
        break;
    }
    case 4: /* one direction only */
        net_cut(perm[0], perm[1], 0);
        break;
    default: /* delays, no cut: whole byte runs in order, a bit over the heartbeat */
        for (int k = 0; k < 2; k++) {
            int a = perm[2 * k], b = perm[2 * k + 1];
            uint32_t d = (uint32_t)rnd_range(200, 1200);
            if (!strcmp(mutant, "nodelay")) /* planted: the delay is never set */
                continue;
            atomic_store(&delay_ms[a][b], d);
            atomic_store(&delay_ms[b][a], d);
            effect_seen = 1;
        }
        delays_applied++;
        break;
    }
    if (shape != 5) {
        net_cut_done();
        effect_seen = 1;
    }
    hold_ms(rnd_range(1500, 4500));
    if (shape == 1) {
        uint32_t n = atomic_load(&nobs);
        for (uint32_t k = n_obs0; k < n; k++)
            if (obs[k].self != l_id) {
                leader_replaced++;
                break;
            }
    }
    net_heal();
}

/* ---- --mutant takeover[-checked]: a node's old client port goes to a foreign server, the table of the workload's
 * clients is stale */
static pid_t foreign_pid;
static int takeover_done;

static void takeover_event(void)
{
    int old;
    node_snap(0, NULL, &old, NULL);
    stop_node(0, SIGKILL);
    char dir[PATH_MAX + 16], pf[PATH_MAX + 128], flag[64], port[16];
    snprintf(dir, sizeof dir, "%s/foreign", rundir);
    mkdir(dir, 0755);
    th_portfile(pf, sizeof pf, dir);
    th_follow_me(flag, sizeof flag);
    snprintf(port, sizeof port, "%d", old);
    const char *bin = getenv("TSDBD") ? getenv("TSDBD") : "./build/tsdbd";
    char *argv[] = {"tsdbd", "--no-auth", flag, "--dir", dir, "--port", port, "--port-file", pf, NULL};
    pid_t pid = fork();
    if (pid < 0)
        die(2, "fork: %s", strerror(errno));
    if (pid == 0) {
        int fd = open("/dev/null", O_WRONLY);
        if (fd >= 0)
            dup2(fd, 2);
        execv(bin, argv);
        _exit(127);
    }
    int got = th_await(pf, pid, 15000);
    if (got != old) {
        fprintf(stderr, "jepsen-cluster: the takeover selftest could not take port %d: %s\n", old,
                got > 0 ? "another port" : th_why);
        die(2, "selftest setup failed");
    }
    foreign_pid = pid;
    /* the foreign server holds a series of node 0's name (in its root, as any plain tsdbd would), so a client that
     * does not check the port it reached writes there and is answered */
    tsdbc *fc = NULL;
    tsdb_sid fsid;
    if (tsdbc_connect("127.0.0.1", old, &fc) != 0 || tsdbc_series(fc, "kvl.n0", 1, &fsid) != 0)
        die(2, "selftest setup failed: the foreign server does not take series kvl.n0");
    tsdbc_close(fc);
    pthread_mutex_lock(&tbl_mu);
    nodes[0].cport_stale = old; /* the planted stale table: the workload's clients keep this port */
    pthread_mutex_unlock(&tbl_mu);
    restart_node(0);
    takeover_done = 1;
}

/* ------------------------------------------------------------------ nemesis dispatch & §10.3 release set */

static void nem_diskloss_dispatch(void)
{
    if (r13_disks_on)
        nem_r13_diskloss();
    else
        nem_diskloss();
}

struct nem_entry {
    const char *name;
    uint64_t bit;
    int fault_idx;
    void (*fn)(void);
    const char *settle_msg;
};

static const struct nem_entry nem_dispatch[] = {
    {"kill",       N_KILL,       0,  nem_kill,              "a kill"},
    {"partition",  N_PARTITION,  1,  nem_partition,         "a partition"},
    {"pause",      N_PAUSE,      2,  nem_pause,             "a pause"},
    {"midcommit",  N_MIDCOMMIT,  3,  nem_midcommit,         "a crash point"},
    {"power",      N_POWER,      4,  nem_power,             "a power loss"},
    {"fwdstall",   N_FWDSTALL,   5,  nem_fwdstall,          "a forward stall"},
    {"kill2",      N_KILL2,      6,  nem_kill2,             "two kills"},
    {"slow",       N_SLOW,       7,  nem_slow,              "a slow disk"},
    {"longdown",   N_LONGDOWN,   8,  nem_longdown,          "a long outage"},
    {"rebuild",    N_REBUILD,    9,  nem_rebuild,           "a rebuild"},
    {"churn",      N_CHURN,      10, nem_churn,             "a transfer or move"},
    {"partial",    N_PARTIAL,    11, nem_partial,           "a partial partition"},
    {"diskloss",   N_DISKLOSS,   12, nem_diskloss_dispatch, "a disk loss"},
    {"rot",        N_ROT,        13, nem_rot,               "a rotted chunk"},
    {"rdma-qperr", N_RDMA_QPERR, 14, nem_rdma_qperr,        "an RDMA QP error"},
    {"rotparity",  N_ROTPARITY,  15, nem_rotparity,         "a rotted parity chunk"},
    {"rotcold",    N_ROTCOLD,    16, nem_rotcold,           "a rotted cold chunk"},
    {"rotyoung",   N_ROTYOUNG,   17, nem_rotyoung,          "a rotted young part"},
    {"rotthenm",   N_ROTTHENM,   18, nem_rotthenm,          "rot then m kills"},
    {"out",        N_OUT,        19, nem_out,               "an out and rebuild"},
    {"back",       N_BACK,       20, nem_back,              "a return during rebuild"},
    {"two",        N_TWO,        21, nem_two,               "two kills (guard)"},
    {"mfail",      N_MFAIL,      22, nem_mfail,             "m stripe kills"},
    {"m1",         N_M1,         23, nem_m1,                "m+1 stripe kills"},
    {"slowloss",   N_SLOWLOSS,   24, nem_slowloss,          "slow then leader loss"},
    {"hold",       N_HOLD,       25, nem_hold,              "a node hold"},
    {"stripeset",  N_STRIPESET,  26, nem_stripeset,         "a stripe pos move"},
    {"full",       N_FULL,       27, nem_full,              "full backpressure"},
    {"hddeio",     N_HDDEIO,     28, nem_hddeio,            "an HDD EIO"},
    {"nvmestuck",  N_NVMESTUCK,  29, nem_nvmestuck,         "a stuck NVMe"},
    {"diskback",   N_DISKBACK,   30, nem_diskback,          "a returning disk"},
    {"nvmefill",   N_NVMEFILL,   31, nem_nvmefill,          "an NVMe fill"},
    {"upgrade",    N_UPGRADE,    32, nem_upgrade,           "a rolling upgrade"},
    {"backup",     N_BACKUP,     33, nem_backup,            "a cluster backup"},
    {"clockjump",  N_CLOCKJUMP,  34, nem_clockjump,         "a clock jump"},
};
#define NNEM_DISPATCH ((int)(sizeof nem_dispatch / sizeof nem_dispatch[0]))

/* Planted mutant `dropnemesis`: drops one implemented entry (`mfail`) from the live dispatch table so both
 * `--release-set --check` and `--release-set --check-built` fail naming it. */
static int dropnemesis_active(void)
{
    const char *env_m = getenv("TSDB_JEPSEN_MUTANT");
    return !strcmp(mutant, "dropnemesis") || (env_m && !strcmp(env_m, "dropnemesis"));
}

static const struct nem_entry *nem_dispatch_find(const char *name)
{
    if (dropnemesis_active() && !strcmp(name, "mfail"))
        return NULL;
    for (int i = 0; i < NNEM_DISPATCH; i++)
        if (!strcmp(nem_dispatch[i].name, name))
            return &nem_dispatch[i];
    return NULL;
}

static const struct nem_entry *nem_dispatch_by_bit(uint64_t bit)
{
    for (int i = 0; i < NNEM_DISPATCH; i++)
        if (nem_dispatch[i].bit == bit) {
            if (dropnemesis_active() && !strcmp(nem_dispatch[i].name, "mfail"))
                return NULL;
            return &nem_dispatch[i];
        }
    return NULL;
}

/* Full §10.3 release nemesis set across replicas=3, 4+2, 8+2, 8+4, 16+4 (docs/design-cluster-data.md §10.3). */
struct release_nem {
    const char *name;
    const char *geometries;
    const char *workloads;
    int seconds;
    const char *step;
    int built;
    int is_convert;
};

static const struct release_nem release_set[] = {
    {"kill",       "replicas=3",       "meta,kv-local,kv,kv-via,classes,users", 300, "R3",     1, 0},
    {"kill",       "4+2,8+2",          "meta,kv,kv-via,classes,users",          300, "R3/R8",  1, 0},
    {"kill",       "8+4,16+4",         "meta,kv,kv-via,classes",                300, "R3/R8",  1, 0},
    {"partition",  "replicas=3",       "meta,kv-local,kv,kv-via,classes,users", 300, "R3",     1, 0},
    {"partition",  "4+2,8+2",          "meta,kv,kv-via,classes,users",          300, "R3/R8",  1, 0},
    {"partition",  "8+4,16+4",         "meta,kv,kv-via,classes",                300, "R3/R8",  1, 0},
    {"partial",    "4+2,8+2,8+4,16+4", "meta,kv,kv-via,classes",                300, "R8",     1, 0},
    {"pause",      "replicas=3",       "meta,kv-local,kv,kv-via,classes,users", 300, "R3",     1, 0},
    {"pause",      "4+2,8+2",          "meta,kv,kv-via,classes,users",          300, "R3/R8",  1, 0},
    {"pause",      "8+4,16+4",         "meta,kv,kv-via,classes",                300, "R3/R8",  1, 0},
    {"midcommit",  "replicas=3",       "meta,kv-local,kv,kv-via,classes",       300, "R3",     1, 0},
    {"midcommit",  "4+2,8+2,8+4,16+4", "meta,kv,kv-via,classes",                300, "R3/R8",  1, 0},
    {"power",      "replicas=3",       "meta,kv-local,kv,kv-via,classes,users", 300, "R3",     1, 0},
    {"power",      "4+2,8+2",          "meta,kv,kv-via,classes,users",          300, "R3/R8",  1, 0},
    {"power",      "8+4,16+4",         "meta,kv,kv-via,classes",                300, "R3/R8",  1, 0},
    {"fwdstall",   "replicas=3,4+2,8+2,8+4,16+4", "meta,kv-via",                           300, "S2",     1, 0},
    {"kill2",      "replicas=3,4+2,8+2,8+4,16+4", "meta,kv,classes",                       300, "R4",     1, 0},
    {"slow",       "replicas=3,4+2,8+2,8+4,16+4", "meta,kv,classes",                       300, "R4",     1, 0},
    {"longdown",   "replicas=3,4+2,8+2,8+4,16+4", "meta,kv,classes",                       300, "R4",     1, 0},
    {"rebuild",    "replicas=3,4+2,8+2,8+4,16+4", "meta,kv,classes",                       300, "R4",     1, 0},
    {"churn",      "replicas=3,4+2,8+2,8+4,16+4", "meta,kv,classes",                       300, "R4",     1, 0},
    {"diskloss",   "replicas=3,4+2,8+2,8+4,16+4", "meta,kv,classes",                       300, "R8/R13", 1, 0},
    {"rot",        "4+2,8+2,8+4,16+4",            "meta,kv,classes",                       300, "R8",     1, 0},
    {"rotparity",  "4+2,8+2,8+4,16+4",            "meta,kv",                               300, "R12",    1, 0},
    {"rotcold",    "4+2,8+2,8+4,16+4",            "meta,kv",                               300, "R12",    1, 0},
    {"rotyoung",   "replicas=3,4+2,8+2,8+4,16+4", "meta,kv",                               300, "R12",    1, 0},
    {"rotthenm",   "4+2,8+2,8+4,16+4",            "meta,kv",                               300, "R12",    1, 0},
    {"out",        "replicas=3,4+2,8+2,8+4,16+4", "meta,kv",                               300, "R9",     1, 0},
    {"back",       "replicas=3,4+2,8+2,8+4,16+4", "meta,kv",                               300, "R9",     1, 0},
    {"two",        "replicas=3,4+2",              "meta,kv",                               300, "R9",     1, 0},
    {"mfail",      "4+2,8+2,8+4,16+4",            "meta,kv",                               300, "R9",     1, 0},
    {"m1",         "4+2,8+2,8+4,16+4",            "meta,kv",                               300, "R9",     1, 0},
    {"slowloss",   "replicas=3,4+2,8+2,8+4,16+4", "meta,kv",                               300, "R9",     1, 0},
    {"hold",       "replicas=3,4+2,8+2,8+4,16+4", "meta,kv",                               300, "R9",     1, 0},
    {"stripeset",  "4+2,8+2,8+4,16+4",            "meta,kv",                               300, "R9",     1, 0},
    {"full",       "replicas=3,4+2,8+2,8+4,16+4", "meta,kv",                               300, "R9",     1, 0},
    {"hddeio",     "replicas=3,4+2,8+2,8+4,16+4", "meta,kv",                               300, "R13",    1, 0},
    {"nvmestuck",  "replicas=3,4+2,8+2,8+4,16+4", "meta,kv",                               300, "R13",    1, 0},
    {"diskback",   "replicas=3,4+2,8+2,8+4,16+4", "meta,kv",                               300, "R13",    1, 0},
    {"nvmefill",   "replicas=3,4+2,8+2,8+4,16+4", "meta,kv",                               300, "R13",    1, 0},
    {"convert",    "replicas=3,4+2,8+2,8+4,16+4", "meta,kv",                               300, "R10",    1, 1},
    {"clockjump",  "replicas=3,4+2,8+2,8+4,16+4", "meta,kv",                               300, "P6",     1, 0},
    {"upgrade",    "replicas=3,4+2,8+2,8+4,16+4", "meta,kv",                               300, "P2",     1, 0},
    {"backup",     "replicas=3,4+2,8+2,8+4,16+4", "meta,kv",                               300, "P3",     1, 0},
    /* needs a verbs device (--peer-rdma on, TSDB_RDMA_REQUIRED=1): tools/cluster-gate.sh runs it on a host tagged ib */
    {"rdma-qperr", "replicas=3,4+2",              "meta,kv",                               300, "RDMA",   1, 0},
};
#define NRELEASE_SET ((int)(sizeof release_set / sizeof release_set[0]))

static int release_entry_has_impl(const struct release_nem *e)
{
    if (!e->built)
        return 0;
    if (e->is_convert)
        return 1; /* live --convert driver in cluster_r10.h */
    return nem_dispatch_find(e->name) != NULL;
}

static int run_release_set(int check_all, int check_built)
{
    int missing = 0, bad_built = 0;
    for (int i = 0; i < NRELEASE_SET; i++) {
        const struct release_nem *e = &release_set[i];
        int live = release_entry_has_impl(e);
        const char *status = !e->built ? "missing" : live ? "built" : "dropped";
        printf("%s\t%s\t%s\t%d\t%s\t%s\n", e->name, e->geometries, e->workloads, e->seconds, e->step, status);
        if (check_built && e->built && !live) {
            fprintf(stderr, "jepsen-cluster: FAIL: release-set: built entry %s (step %s) is missing from dispatch table\n",
                    e->name, e->step);
            bad_built++;
        }
        if (check_all && (!e->built || !live)) {
            fprintf(stderr, "jepsen-cluster: release-set: missing %s (step %s%s)\n", e->name, e->step,
                    e->built && !live ? ", dropped from dispatch table" : "");
            missing++;
        }
    }
    fflush(stdout);
    return (missing || bad_built) ? 1 : 0;
}

/* ------------------------------------------------------------------ the run */

static int cluster_form(void)
{
    meta_settings_default(&S);
    S.node_timeout_ms = 1500;
    S.heartbeat_ms = 200;
    S.lease_s = 4;
    /* classes with R4_REPLAY_ON_MAIN 0 (before r4-replay): a promoted writer decides no class switch while a member's
     * log may still replay below its attach (CLS_DEFER, design-cluster.md 8.3: the replay floor was the members' log
     * start, which the keep caps hold up to repl_retain_s back); with the default 30 min every failover ended the
     * switches for the rest of the run. 30 s
     * lets the floor pass the attach about 31 s after a promotion (flushes every 500 ms); under kill and power a new
     * epoch comes every 5 to 14 s, so those runs switch in the quiet tail after the last heal (classes_tail, up to
     * CLASSES_TAIL_MS). Shorter caps strand a member that fell further behind than them: it needs a snapshot, which
     * is not built yet (r3e-fix14: 3 s left a learner behind in 4 of 13 runs, a partition-only run among them;
     * r3e-fix15: 10 s in 2 of 13, a learner killed again and again while it caught up). */
    if (retain_eff > 0) { /* --retain-s, longdown's 3 s (classes' CLASSES_RETAIN_S only with R4_REPLAY_ON_MAIN 0) */
        S.repl_retain_s = (uint32_t)retain_eff;
        S.repl_retain_down_gb = 0; /* longdown / --retain-s tests snapshot catch-up past repl_retain_s (E29 off) */
    }
    if (opt_geometry[0] || (nemeses & N_R9)) { /* R9 D24: scaled failure-handling timers */
        S.rebuild_after_s = 15;
        S.failstop_out_s = 3;
        S.opening_hold_s = 20;
        S.out_guard_hold_s = 30;
        S.voter_replace_s = 10; /* replace permanently killed voters in multi-round `out` runs so Raft keeps quorum */
    }
    if ((nemeses & N_HOLD) && retain_eff == 0) {
        S.repl_retain_s = 3; /* short normal cap while keeping E29 repl_retain_down_gb=64 -> 0 snapshots on hold */
    }
    if (nemeses & N_R12) { /* R12 test pace via cluster init settings (D2, E25): pass finishes well within 60 s */
        S.scrub_days = 1;
        S.scrub_mb_s = 20;
        /* chunkscrub.c:record_damage counts damage per pass rather than per distinct chunk, so retired rotted chunks
         * skipped by repair are counted again on every 400 ms test pass until E14 GC removes them; keep
         * scrub_out_count high enough that rotparity does not trigger an unintended store OUT near end of run. */
        S.scrub_out_count = 100000;
    }
    if (r13_disks_on || (nemeses & N_R13)) { /* R13 (§15.9, D21): scaled disk stall & device OUT timers */
        S.disk_stall_s = 2;
        if (opt_rebuild_after_s > 0)
            S.rebuild_after_s = (uint32_t)opt_rebuild_after_s;
        else if (nemeses & N_DISKBACK)
            S.rebuild_after_s = opt_diskback_hold_s > 0 ? (uint32_t)(opt_diskback_hold_s + 30) : 25u;
        else if (nemeses & N_DISKLOSS)
            S.rebuild_after_s = 10u;
        else
            S.rebuild_after_s = 20u;
        /* Short failstop_out_s (3 s) for hddeio/diskloss, but >= rebuild_after_s for nvmestuck/diskback so a
         * transient fast-disk stall (LOCAL_FAULT while hung) does not evict kvr before the disk heals. */
        if ((nemeses & (N_HDDEIO | N_DISKLOSS)) && !(nemeses & (N_NVMESTUCK | N_DISKBACK)))
            S.failstop_out_s = 3;
        else
            S.failstop_out_s = S.rebuild_after_s > 20u ? S.rebuild_after_s : 20u;
    }
    if (soak_on) {
        S.scrub_days = 1;
        S.scrub_mb_s = 20;
        S.scrub_out_count = 100000;
        S.rebuild_after_s = seconds <= 300 ? 15u : (seconds >= 1800 ? 600u : 60u);
        S.failstop_out_s = 3;
        S.opening_hold_s = 20;
        S.out_guard_hold_s = 30;
        S.voter_replace_s = seconds >= 1800 ? 600u : 10u;
        if (retain_eff == 0)
            S.repl_retain_s = seconds <= 300 ? 10u : 60u;
    }
    /* Any S.* override added here must be mirrored in ju_init_cluster() (cluster_users.h), which runs
     * `tsdb cluster init --superuser` instead of CLUSTER_OP_INIT on odd-seed --auth runs. */
    uint8_t req[4 * (META_SETTINGS_WORDS + 1)]; /* 64 overflowed since the settings grew past 15 words (ASan) */
    size_t rl = cluster_settings_encode(&S, META_MODE_REPLICATED, req);
    int rc = (want_auth && (seed & 1)) ? ju_init_cluster(0) : admin_real(0, CLUSTER_OP_INIT, req, rl, 0, 10000);
    if (rc != 0)
        die(1, "init: %s", cluster_strerror(rc));
    int64_t t0 = now_ms();
    for (;;) {
        struct view v;
        if (view_get(0, &v, 2000) == 0) {
            int lead = v.st.role == RAFT_LEADER_ROLE;
            atomic_store(&nodes[0].id, v.st.self);
            view_free(&v);
            if (lead)
                break;
        }
        if (now_ms() - t0 > 30000)
            die(1, "node 0 does not lead the cluster it initialised");
        usleep(100000);
    }
    if (want_auth)
        ju_make_superuser(0); /* before the others join, as `tsdb cluster init --superuser` */
    for (int i = 1; i < nn; i++) {
        char padv[META_ADDR_MAX];
        snprintf(padv, sizeof padv, "127.0.0.1:%d", nodes[i].proxy_port);
        uint8_t nr[META_ADDR_MAX + 2];
        size_t n = strlen(padv);
        nr[0] = (uint8_t)n;
        nr[1] = (uint8_t)(n >> 8);
        memcpy(nr + 2, padv, n);
        rc = admin_real(0, CLUSTER_OP_NODE_ADD, nr, n + 2, 1, 15000);
        if (rc != 0)
            die(1, "node add of node %d: %s", i, cluster_strerror(rc));
        t0 = now_ms();
        while (!atomic_load(&nodes[i].id)) {
            struct view v;
            if (view_get(i, &v, 2000) == 0) {
                if (v.st.self && v.st.mode != CLUSTER_MODE_NONE)
                    atomic_store(&nodes[i].id, v.st.self);
                view_free(&v);
            }
            if (now_ms() - t0 > 30000)
                die(1, "node %d got no member id", i);
            usleep(100000);
        }
    }
    atomic_store(&table_ready, 1);
    return 0;
}

static int rm_cb(const char *p, const struct stat *sb, int flag, struct FTW *ftw)
{
    (void)sb;
    (void)flag;
    (void)ftw;
    return remove(p);
}
static void rmtree(const char *path) { nftw(path, rm_cb, 16, FTW_DEPTH | FTW_PHYS); }

/* --selftest-checker: checks 1-5 and the election check on histories made here (no cluster). A history that is
 * right passes; each plant (one thing wrong in it) must be found by the check that is meant for it, so a broken
 * comparison in a check fails `make jepsen-cluster-selftest` and no longer passes every gate. */
static struct hist *st_hist(void)
{
    struct hist *h = calloc(1, sizeof *h);
    if (!h)
        die(2, "out of memory");
    snprintf(h->name, sizeof h->name, "selftest");
    h->w = calloc(8, sizeof *h->w);
    h->nw = 3;
    /* write 1: keys 0 and 1 together, acknowledged; write 2: key 0, acknowledged; write 3: key 0, refused */
    h->w[0] = (struct wr){.nk = 2, .keys = {0, 1}, .st = WS_OK, .begin = 10, .end = 20};
    h->w[1] = (struct wr){.nk = 1, .keys = {0}, .st = WS_OK, .begin = 30, .end = 40};
    h->w[2] = (struct wr){.nk = 1, .keys = {0}, .st = WS_FAIL, .begin = 45, .end = 46};
    for (int s = 0; s < 2; s++) {
        h->r[s] = calloc(4, sizeof **h->r);
        h->rcap[s] = 4;
    }
    h->nr[0] = 2;
    h->r[0][0] = (struct rd){.begin = 50, .end = 60};
    h->r[0][0].seen[0] = 2;
    h->r[0][0].seen[1] = 1;
    h->r[0][1] = (struct rd){.begin = 70, .end = 80};
    h->r[0][1].seen[0] = 2;
    h->r[0][1].seen[1] = 1;
    h->final[0] = 2;
    h->final[1] = 1;
    h->have_final = 1;
    return h;
}
static void st_free(struct hist *h)
{
    free(h->w);
    for (int s = 0; s < 2; s++)
        free(h->r[s]);
    free(h);
}

static int selftest_checker(void)
{
    int bad = 0;
    struct plant {
        const char *what;
        int kind; /* the check that must fire, -1: none may */
    } pl[] = {
        {"a right history", -1},
        {"a write nobody made is seen", V_VALID},
        {"a refused write is seen", V_VALID},
        {"a write is seen at a key it did not write", V_VALID},
        {"a write seen before it began", V_VALID},
        {"the final state lacks an acknowledged write", V_DURABLE},
        {"the final state ends with an older write", V_DURABLE},
        {"half of a two-key write is seen", V_ATOMIC},
        {"an acknowledged write is not seen after its ack", V_STALE},
        {"an older write is seen after a newer one was acknowledged", V_STALE},
        {"a session reads back in time", V_MONO},
        {"a client's read after its own acknowledged write shows an older one", V_RYW},
        {"a client reads its own acknowledged write back", -1},
        {"a write held past the forward age at its entry node is acknowledged", V_OLD},
        {"a write that began late in a stall window is acknowledged", -1},
        {"a write held past the forward age is refused, as it must be", -1},
    };
    for (unsigned t = 0; t < sizeof pl / sizeof *pl; t++) {
        struct hist *h = st_hist();
        memset(viol_by, 0, sizeof viol_by);
        switch (t) {
        case 1: h->r[0][1].seen[0] = 77; break;
        case 2: h->r[0][1].seen[0] = 3; break;
        case 3: h->r[0][1].seen[5] = 1; break; /* write 1 wrote keys 0 and 1 only */
        case 4: h->r[0][0].seen[0] = 2; h->r[0][0].end = 25; break; /* write 2 began at 30 */
        case 5: h->final[0] = 0; break;
        case 6: h->final[0] = 1; break; /* write 1 is older than the acknowledged write 2 */
        case 7: h->r[0][1].seen[0] = 1; h->r[0][1].seen[1] = 0; break; /* write 1 at key 0, nothing at its key 1 */
        case 8: h->r[0][1].seen[0] = 0; h->r[0][1].seen[1] = 0; break;
        case 9: h->r[0][1].seen[0] = 1; break;
        case 10: /* nothing acknowledged after write 1: write 2 is indeterminate, seen once, then write 1 again */
            h->w[1].st = WS_INDET;
            h->w[1].end = INT64_MAX;
            h->r[0][1].seen[0] = 1;
            h->have_final = 0;
            break;
        case 11: /* write 2 (key 0) was acknowledged on the connection; the read right after shows write 1 */
            h->nr[1] = 1;
            h->r[1][0] = (struct rd){.begin = 41, .end = 42, .own = 2};
            h->r[1][0].seen[0] = 1;
            h->r[1][0].seen[1] = 1;
            h->w[1].end = 40;
            h->nr[0] = 0; /* only the session of the client is judged: the read is stale for check 4 as well, by design */
            break;
        case 12:
            h->nr[1] = 1;
            h->r[1][0] = (struct rd){.begin = 50, .end = 51, .own = 2};
            h->r[1][0].seen[0] = 2;
            h->r[1][0].seen[1] = 1;
            break;
        case 13: case 14: case 15:
            /* a stall window of node 0 from 1000 to 3000 ms (ns): write 2 began at 1100 ms */
            stalls[0] = (struct stall_win){.node = 0, .ts = 1000000000LL, .te = 3000000000LL};
            nstalls = 1;
            h->w[1].begin = t == 14 ? 2400000000LL : 1100000000LL;
            h->w[1].end = 3010000000LL;
            h->w[1].st = t == 15 ? WS_FAIL : WS_OK;
            if (t == 15)
                h->final[0] = 1; /* a refused write is never the final value */
            h->w[0].begin = 10;
            h->have_final = 0; /* the reads are of the unplanted history: only check 7 is under test */
            h->nr[0] = 0;
            break;
        }
        uint64_t ia = 0;
        int n = check_hist(h, &ia);
        int total = 0;
        for (int k = 0; k < V_KINDS; k++)
            total += viol_by[k];
        int ok = pl[t].kind < 0 ? n == 0 && total == 0 : n > 0 && viol_by[pl[t].kind] > 0;
        printf("selftest-checker: %-62s %s\n", pl[t].what, ok ? "ok" : "NOT FOUND");
        if (!ok)
            bad++;
        nstalls = 0;
        st_free(h);
    }
    /* election safety: two leaders in one term; one in each of two terms passes */
    struct obs e1[] = {{3, 1}, {3, 2}}, e2[] = {{3, 1}, {4, 2}, {4, 2}};
    struct obs *keep = obs;
    unsigned terms, changes;
    obs = e1;
    atomic_store(&nobs, 2);
    int two = check_election_safety(&terms, &changes);
    obs = e2;
    atomic_store(&nobs, 3);
    int fine = check_election_safety(&terms, &changes);
    obs = keep;
    atomic_store(&nobs, 0);
    printf("selftest-checker: %-62s %s\n", "two leaders in one term", two ? "ok" : "NOT FOUND");
    printf("selftest-checker: %-62s %s\n", "one leader in each of two terms passes", !fine ? "ok" : "FALSE ALARM");
    if (!two || fine)
        bad++;
    bad += ju_selftest();
    if (bad) {
        fprintf(stderr, "selftest-checker: %d check(s) did not do what they are for\n", bad);
        return 1;
    }
    printf("selftest-checker: ok\n");
    return 0;
}

/* ------------------------------------------------------------------ P6 72-hour soak harness */

#define SOAK_MAX_VOLS 6
#define SOAK_STREAM_SERIES 16
#define SOAK_ORACLE_KEYS 32
/* The ring of the worker's operations holds the retention window it checks: the worker issues at most 15 records a second
 * (a stream insert per tick of 100 ms, and every sixth tick a bulk insert, a delete and a replace), 20 are counted. The
 * short soaks (retention 6 s or 10 s) keep 16384; the 72 h soak (1 h) 76,000 of 24 B. Rows older than the ring are not
 * read, and rows that have settled, been scrubbed and rebuilt are the old ones. */
static size_t soak_rec_max = 16384;
#define SOAK_REC_MAX soak_rec_max
#define SOAK_ARCH_ROWS 4000
#define SOAK_ARCH_STEP_MS 20
#define SOAK_ROWS_MARGIN_MS 30000 /* stay this far above the retention cutoff (a tenth of a short retention) */
/* The engine's retention clock may run this far ahead of the harness's: a promoted leader starts from the last committed
 * MK_NOW, whose bound is the old leader's wall clock + 2 s (RET_CLOCK_FAILOVER_MARGIN_MS, src/internal.h; by design,
 * docs/tasks/retention-clock.md), and 200 ms for the reading itself. With the 200 ms alone 11 of 48 honest 45 s soaks
 * said "acked row missing" after a failover: the oldest rows of the window, never one above the oldest row returned. */
#define SOAK_ROWS_SKEW_MS (2000 + 200)
#define SOAK_ROWS_LAG_MS 1000     /* and this far below now: a tick that starts later issues from 600 ms below its own now (tick_floor covers the one in progress) */

/* One operation of the worker on the stream series (all SOAK_STREAM_SERIES at every ts of [lo, hi)), the bulk series,
 * or a delete of [lo, hi) on stream series 0, a replace of the one ts lo on stream series 1. */
enum { SR_STREAM, SR_BULK, SR_DELETE, SR_REPLACE };
enum { SS_INFLIGHT, SS_ACKED, SS_FAILED }; /* in flight and failed are both "may have been applied, now or later" */
struct soak_rec {
    int64_t lo, hi;
    uint8_t kind, state;
};

struct soak_vol {
    char name[META_NAME_MAX];
    uint32_t number;
    uint8_t ec_k, ec_m, replicas;
    _Atomic int leader;
    int rep_nodes[META_REPLICAS_MAX];
    int nrep;
    tsdb_sid sid_stream[SOAK_STREAM_SERIES];
    tsdb_sid sid_bulk;
    tsdb_sid sid_oracle;
    tsdb_sid sid_arch; /* no retention, written once at setup (soak_arch_load), compared in full by soak_arch_verify */
    /* The rows check (soak_rows_verify_vol): what the worker did to the stream and bulk series, in the order it did it,
     * under omu. The ring forgets the oldest; rec_lost_ts is the newest ts a forgotten record covered. */
    struct soak_rec *rec;
    uint64_t nrec;
    int64_t rec_lost_ts;
    int64_t tick_floor; /* under omu: the lowest ts of what the worker's tick in progress may still issue (0: no tick) */
    _Atomic uint64_t rows_checks, rows_skipped; /* the window reads of this volume that read, and that did not */
    _Atomic uint64_t ingested_rows;
    _Atomic uint64_t ingested_bytes;
    _Atomic uint64_t deletes_ok;
    _Atomic uint64_t replaces_ok;
    _Atomic uint64_t bulk_ok;
    pthread_mutex_t omu;
    uint32_t o_seq;
    uint32_t o_acked[SOAK_ORACLE_KEYS];
    uint32_t o_inflight[SOAK_ORACLE_KEYS];
    uint64_t base_disk_bytes;
    uint64_t base_partitions;
    uint64_t last_disk_bytes;
    uint64_t last_partitions;
    uint64_t max_disk_bytes;
    uint64_t max_partitions;
    int post_warmup_samples;
    int disk_growth_consec;
    int disk_growth_bad;
    char disk_growth_msg[256];
};

static struct soak_vol soak_vols[SOAK_MAX_VOLS];
static int soak_nvols;
static _Atomic uint64_t soak_rows_checks, soak_rows_rows, soak_rows_skipped;
static _Atomic int soak_run;
static pthread_t soak_threads[SOAK_MAX_VOLS];
static int soak_nthreads;
static pthread_mutex_t soak_res_mu = PTHREAD_MUTEX_INITIALIZER;
static FILE *soak_csv_fp, *soak_csv_opt_fp;
static char soak_csv_path[PATH_MAX], soak_csv_opt_path[PATH_MAX];
static int64_t soak_t0_ms;
static int64_t soak_oracle_base_ts;
static int64_t soak_arch_base_ts; /* the arch series' rows start here, at the start of the run (see soak_arch_row) */
static _Atomic unsigned soak_oracle_bad;
static _Atomic uint64_t soak_oracle_checks;
static char soak_oracle_msg[256];
static uint64_t soak_max_settle_keys, soak_max_settle_oldest_s;
static uint64_t soak_max_young_scrub_s, soak_max_chunk_scrub_s;
static uint64_t soak_metrics_scrapes_ok;
static uint64_t soak_base_chunk_bytes, soak_max_chunk_bytes;
static int soak_chunk_post_samples;
static int soak_bounds_bad;
static char soak_bounds_msg[256];
static unsigned soak_faults_run;

static char soak_targets_path[PATH_MAX], soak_events_path[PATH_MAX];
static char soak_ops_log_path[PATH_MAX], soak_done_path[PATH_MAX], soak_bk_dir[PATH_MAX];
static pthread_mutex_t soak_events_mu = PTHREAD_MUTEX_INITIALIZER;
static FILE *soak_events_fp, *soak_ops_fp;
static int64_t soak_sample_next_ms;

struct soak_op_rec {
    char kind[32];
    int64_t start_s;
    int64_t dur_s;
    int ok;
    char detail[256];
};
static struct soak_op_rec *soak_ops_hist;
static size_t soak_ops_n, soak_ops_cap;
static int soak_ops_fail;

struct soak_bk_vol {
    char name[META_NAME_MAX];
    uint32_t number;
    uint8_t redundancy, ec_k, ec_m;
    uint32_t nrep;
    uint32_t floor_acked[SOAK_ORACLE_KEYS];
    uint32_t ceil_inflight[SOAK_ORACLE_KEYS];
};
static int soak_have_bk;
static uint64_t soak_bk_id;
static int soak_bk_nvols;
static struct soak_bk_vol soak_bk_vols[SOAK_MAX_VOLS];

static void soak_pick_kvr_geom(int nodes_n, int *ec_k, int *ec_m, int *reps)
{
    if (ec_settles && nodes_n >= 7) {
        *ec_k = 4;
        *ec_m = 2;
        *reps = 3;
    } else if (ec_settles && nodes_n >= 5) {
        *ec_k = 2;
        *ec_m = 2;
        *reps = 3;
    } else if (ec_settles && nodes_n >= 4) {
        *ec_k = 2;
        *ec_m = 1;
        *reps = 2;
    } else {
        *ec_k = 0;
        *ec_m = 0;
        *reps = 3;
    }
}

static int64_t soak_wall_ms(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    return (int64_t)ts.tv_sec * 1000LL + ts.tv_nsec / 1000000LL;
}

static void soak_fmt_wall(char *buf, size_t cap)
{
    time_t t = time(NULL);
    struct tm tm;
    gmtime_r(&t, &tm);
    strftime(buf, cap, "%Y-%m-%dT%H:%M:%SZ", &tm);
}

struct soak_sample_pt {
    int64_t ts_s;
    int inc;
    int64_t age_s;
    uint64_t rss;
    uint64_t fds;
    uint64_t thr;
    unsigned roles;
};

/* The samples of one server life with one set of roles, and only those are compared. A role is a volume the server holds, a
 * volume it leads, or the metadata group's lead (soak_roles_of), counted from the first time in this life on: what it costs is
 * no drift, and is not all given back when the role goes. Taking over an erasure-coded volume (a move, the cluster's own after
 * a server was OUT too) is 200 to 230 descriptors and 360 to 490 threads, leading a volume about 20 MB on top of 99. The
 * set only grows, so it is soon full in a long run, and from there on any growth counts. */
struct soak_inc_buf {
    int id;
    unsigned roles;
    struct soak_sample_pt *pts;
    size_t n, cap;
};

static int cmp_u64(const void *a, const void *b)
{
    uint64_t va = *(const uint64_t *)a, vb = *(const uint64_t *)b;
    return va < vb ? -1 : (va > vb ? 1 : 0);
}

static double soak_median_u64(const uint64_t *vals, size_t n)
{
    if (n == 0)
        return 0.0;
    if (n == 1)
        return (double)vals[0];
    if (n == 2)
        return 0.5 * ((double)vals[0] + (double)vals[1]);
    uint64_t *tmp = malloc(n * sizeof *tmp);
    if (!tmp)
        die(2, "out of memory");
    memcpy(tmp, vals, n * sizeof *tmp);
    qsort(tmp, n, sizeof *tmp, cmp_u64);
    double med = (n & 1) ? (double)tmp[n / 2] : 0.5 * ((double)tmp[n / 2 - 1] + (double)tmp[n / 2]);
    free(tmp);
    return med;
}

/* The most that a median may be: 110% of the baseline, and in a short run at least `slack` more than it. A short run is
 * still warming up (the first merges, settles and queries of each thread, pools that start their workers at first use):
 * 8 MiB, 32 descriptors or 40 threads more are not a leak at any size. The slack once ended at a baseline of 40 MB, where
 * the limit fell from 49.2 MB to 45: an honest run at 43.3 MB failed at 48.1. From 80 MB on the 110% are the larger of the
 * two. Used for the windows of one life and for one life against the first: a server that started a pool of 32 workers
 * in its second life only went from 224 threads to 256 and failed (2026-12-25). */
#define SOAK_SLACK_RSS_KB 8192.0
#define SOAK_SLACK_FDS 32.0
#define SOAK_SLACK_THREADS 40.0
static double soak_drift_limit(double base, double slack, int64_t span_s, char *what, size_t cap)
{
    double limit = base * 1.10;
    if (span_s < 300 && base > 0.0 && base + slack > limit) {
        snprintf(what, cap, "short-run limit %.0f of", base + slack);
        return base + slack;
    }
    snprintf(what, cap, "110%% of");
    return limit;
}

static int soak_check_pt_windows(const struct soak_sample_pt *pts, size_t m, int node, int inc_id, const char *scope,
                                 double floor_rss, double floor_fds, double floor_thr, int64_t span_s, char *err,
                                 size_t err_cap)
{
    if (m < 2)
        return 0;
    size_t w = m >= 4 ? 3 : 1;
    size_t start_j = m >= 6 ? 3 : 1;
    uint64_t *rss = malloc(m * sizeof *rss);
    uint64_t *fds = malloc(m * sizeof *fds);
    uint64_t *thr = malloc(m * sizeof *thr);
    if (!rss || !fds || !thr)
        die(2, "out of memory");
    for (size_t i = 0; i < m; i++) {
        rss[i] = pts[i].rss;
        fds[i] = pts[i].fds;
        thr[i] = pts[i].thr;
    }
    double base_rss = soak_median_u64(rss, w);
    double base_fds = soak_median_u64(fds, w);
    double base_thr = soak_median_u64(thr, w);
    if (floor_rss > base_rss)
        base_rss = floor_rss;
    if (floor_fds > base_fds)
        base_fds = floor_fds;
    if (floor_thr > base_thr)
        base_thr = floor_thr;
    char wr[48], wf[48], wt[48];
    double rss_limit = soak_drift_limit(base_rss, SOAK_SLACK_RSS_KB, span_s, wr, sizeof wr);
    double fds_limit = soak_drift_limit(base_fds, SOAK_SLACK_FDS, span_s, wf, sizeof wf);
    double thr_limit = soak_drift_limit(base_thr, SOAK_SLACK_THREADS, span_s, wt, sizeof wt);
    int bad = 0;
    for (size_t j = start_j; j + w <= m; j++) {
        double cr = soak_median_u64(rss + j, w);
        double cf = soak_median_u64(fds + j, w);
        double ct = soak_median_u64(thr + j, w);
        int eff_inc = inc_id >= 0 ? inc_id : pts[j + w - 1].inc;
        if (base_rss > 0.0 && cr > rss_limit) {
            snprintf(err, err_cap,
                     "RSS drift on node %d (%s inc %d, ts %" PRId64 "): median vm_rss_kb=%.0f > %s early baseline %.0f",
                     node, scope, eff_inc, pts[j + w - 1].ts_s, cr, wr, base_rss);
            bad = -1;
            break;
        }
        if (base_fds > 0.0 && cf > fds_limit) {
            snprintf(err, err_cap, "FDs drift on node %d (%s inc %d, ts %" PRId64 "): median fds=%.1f > %s early baseline %.1f",
                     node, scope, eff_inc, pts[j + w - 1].ts_s, cf, wf, base_fds);
            bad = -1;
            break;
        }
        if (base_thr > 0.0 && ct > thr_limit) {
            snprintf(err, err_cap,
                     "Threads drift on node %d (%s inc %d, ts %" PRId64 "): median threads=%.1f > %s early baseline %.1f",
                     node, scope, eff_inc, pts[j + w - 1].ts_s, ct, wt, base_thr);
            bad = -1;
            break;
        }
    }
    free(rss);
    free(fds);
    free(thr);
    return bad;
}

static int soak_inc_median(const struct soak_inc_buf *ib, double *mrss, double *mfds, double *mthr)
{
    if (ib->n == 0)
        return -1;
    uint64_t *rss = malloc(ib->n * sizeof *rss);
    uint64_t *fds = malloc(ib->n * sizeof *fds);
    uint64_t *thr = malloc(ib->n * sizeof *thr);
    if (!rss || !fds || !thr)
        die(2, "out of memory");
    for (size_t i = 0; i < ib->n; i++) {
        rss[i] = ib->pts[i].rss;
        fds[i] = ib->pts[i].fds;
        thr[i] = ib->pts[i].thr;
    }
    *mrss = soak_median_u64(rss, ib->n);
    *mfds = soak_median_u64(fds, ib->n);
    *mthr = soak_median_u64(thr, ib->n);
    free(rss);
    free(fds);
    free(thr);
    return 0;
}

/* Two-pass streaming resource CSV checker (O(1) across 72 h, no fixed incarnation cap).
 * Returns 0 ok, 1 drift/insufficient samples, 2 I/O or malformed CSV. */
static int soak_check_csv_internal(const char *path, int apply_leak_mut, size_t *samples_out, char *err, size_t err_cap)
{
    FILE *f = fopen(path, "r");
    if (!f) {
        snprintf(err, err_cap, "open %s: %s", path, strerror(errno));
        return 2;
    }
    char ln[512];
    int64_t min_ts = INT64_MAX, max_ts = INT64_MIN;
    int max_node = -1;
    uint8_t node_seen[MAXN];
    memset(node_seen, 0, sizeof node_seen);
    size_t total_rows = 0;

    /* Pass 1: validate format and determine global time span and active nodes. */
    while (fgets(ln, sizeof ln, f)) {
        if (ln[0] == '#' || ln[0] == '\n' || !strncmp(ln, "ts_s,", 5))
            continue;
        long long ts_s = 0, age_s = 0;
        int node = 0, inc = 0;
        unsigned long long rss = 0;
        unsigned fds = 0, thr = 0;
        if (sscanf(ln, "%lld,%d,%d,%lld,%llu,%u,%u", &ts_s, &node, &inc, &age_s, &rss, &fds, &thr) != 7) {
            snprintf(err, err_cap, "malformed CSV row in %.200s: %.120s", path, ln);
            fclose(f);
            return 2;
        }
        if (node < 0 || node >= MAXN) {
            snprintf(err, err_cap, "invalid node %d in %s", node, path);
            fclose(f);
            return 2;
        }
        if ((int64_t)ts_s < min_ts)
            min_ts = (int64_t)ts_s;
        if ((int64_t)ts_s > max_ts)
            max_ts = (int64_t)ts_s;
        if (node > max_node)
            max_node = node;
        node_seen[node] = 1;
        total_rows++;
    }
    if (samples_out)
        *samples_out = total_rows;
    if (total_rows == 0) {
        snprintf(err, err_cap, "no resource samples recorded in %s", path);
        fclose(f);
        return 1;
    }

    int64_t span_s = max_ts - min_ts;
    int64_t warmup_s = span_s >= 172800 ? 86400 : (span_s >= 300 ? span_s / 3 : (span_s >= 6 ? span_s / 2 : 0));
    int64_t inc_warmup_s = warmup_s > 300 ? 300 : (warmup_s > 4 ? 4 : warmup_s);

    /* Pass 2: evaluate one node at a time to keep memory bounded over 72 h. */
    int rc = 0;
    for (int node = 0; node <= max_node && rc == 0; node++) {
        if (!node_seen[node])
            continue;
        rewind(f);
        struct soak_inc_buf *incs = NULL;
        size_t ninc = 0, cinc = 0;
        struct soak_sample_pt *all_pw = NULL;
        size_t n_pw = 0, c_pw = 0;
        unsigned leak_idx = 0;
        int first_node_inc = -1, last_inc = -1;
        unsigned last_roles = 0;
        int64_t roles_since = INT64_MIN;

        while (fgets(ln, sizeof ln, f)) {
            if (ln[0] == '#' || ln[0] == '\n' || !strncmp(ln, "ts_s,", 5))
                continue;
            long long ts_s = 0, age_s = 0;
            int rnode = 0, inc = 0;
            unsigned long long rss = 0;
            unsigned fds = 0, thr = 0, roles = 0; /* roles: the last column, which a file of an older run does not have */
            if (sscanf(ln, "%lld,%d,%d,%lld,%llu,%u,%u,%u", &ts_s, &rnode, &inc, &age_s, &rss, &fds, &thr, &roles) < 7)
                continue;
            if (rnode != node)
                continue;
            if (first_node_inc < 0)
                first_node_inc = inc;
            if (inc == last_inc && roles != last_roles)
                roles_since = (int64_t)ts_s; /* a new role in this life: it settles in like a start */
            else if (inc != last_inc)
                roles_since = INT64_MIN;
            last_inc = inc;
            last_roles = roles;
            if (apply_leak_mut) {
                unsigned k = leak_idx++;
                rss = (unsigned long long)((double)rss * pow(1.03, (double)k));
            }
            if ((int64_t)ts_s - min_ts < warmup_s)
                continue;
            if (inc != first_node_inc && (int64_t)age_s < inc_warmup_s)
                continue;
            if (roles_since != INT64_MIN && (int64_t)ts_s - roles_since < inc_warmup_s)
                continue;

            struct soak_sample_pt pt = {
                .ts_s = (int64_t)ts_s,
                .inc = inc,
                .age_s = (int64_t)age_s,
                .rss = (uint64_t)rss,
                .fds = (uint64_t)fds,
                .thr = (uint64_t)thr,
                .roles = roles,
            };
            if (n_pw == c_pw) {
                c_pw = c_pw ? c_pw * 2 : 128;
                struct soak_sample_pt *np = realloc(all_pw, c_pw * sizeof *np);
                if (!np)
                    die(2, "out of memory");
                all_pw = np;
            }
            all_pw[n_pw++] = pt;

            size_t found = ninc;
            for (size_t k = 0; k < ninc; k++)
                if (incs[k].id == inc && incs[k].roles == roles) {
                    found = k;
                    break;
                }
            if (found == ninc) {
                if (ninc == cinc) {
                    cinc = cinc ? cinc * 2 : 8;
                    struct soak_inc_buf *ni = realloc(incs, cinc * sizeof *ni);
                    if (!ni)
                        die(2, "out of memory");
                    incs = ni;
                }
                incs[ninc++] = (struct soak_inc_buf){.id = inc, .roles = roles, .pts = NULL, .n = 0, .cap = 0};
            }
            struct soak_inc_buf *ib = &incs[found];
            if (ib->n == ib->cap) {
                ib->cap = ib->cap ? ib->cap * 2 : 64;
                struct soak_sample_pt *np = realloc(ib->pts, ib->cap * sizeof *np);
                if (!np)
                    die(2, "out of memory");
                ib->pts = np;
            }
            ib->pts[ib->n++] = pt;
        }

        if (n_pw < 3) {
            snprintf(err, err_cap, "insufficient post-warmup samples on node %d (%zu < 3)", node, n_pw);
            rc = 1;
        } else {
            /* each set of roles on its own: its first life is the baseline of its later ones */
            for (size_t g = 0; g < ninc && rc == 0; g++) {
                const unsigned roles = incs[g].roles;
                int seen = 0;
                for (size_t k = 0; k < g; k++)
                    seen |= incs[k].roles == roles;
                if (seen)
                    continue;
                int have_first_inc = 0, first_inc_id = -1;
                double first_rss = 0.0, first_fds = 0.0, first_thr = 0.0;
                size_t lives = 0;
                for (size_t ik = g; ik < ninc && rc == 0; ik++) {
                    if (incs[ik].n == 0 || incs[ik].roles != roles)
                        continue;
                    lives++;
                    if (soak_check_pt_windows(incs[ik].pts, incs[ik].n, node, incs[ik].id, "steady",
                                              have_first_inc ? first_rss : 0.0, have_first_inc ? first_fds : 0.0,
                                              have_first_inc ? first_thr : 0.0, span_s, err, err_cap) != 0) {
                        rc = 1;
                        break;
                    }
                    double mr = 0.0, mf = 0.0, mt = 0.0;
                    (void)soak_inc_median(&incs[ik], &mr, &mf, &mt);
                    if (!have_first_inc) {
                        first_rss = mr;
                        first_fds = mf;
                        first_thr = mt;
                        first_inc_id = incs[ik].id;
                        have_first_inc = 1;
                    } else {
                        char wr[48], wf[48], wt[48];
                        double lr = soak_drift_limit(first_rss, SOAK_SLACK_RSS_KB, span_s, wr, sizeof wr);
                        double lf = soak_drift_limit(first_fds, SOAK_SLACK_FDS, span_s, wf, sizeof wf);
                        double lt = soak_drift_limit(first_thr, SOAK_SLACK_THREADS, span_s, wt, sizeof wt);
                        if (first_rss > 0.0 && mr > lr) {
                            snprintf(err, err_cap,
                                     "RSS drift across incarnations on node %d (inc %d median %.0f kB > %s inc %d median %.0f kB)",
                                     node, incs[ik].id, mr, wr, first_inc_id, first_rss);
                            rc = 1;
                        } else if (first_fds > 0.0 && mf > lf) {
                            snprintf(err, err_cap,
                                     "FDs drift across incarnations on node %d (inc %d median %.1f > %s inc %d median %.1f)",
                                     node, incs[ik].id, mf, wf, first_inc_id, first_fds);
                            rc = 1;
                        } else if (first_thr > 0.0 && mt > lt) {
                            snprintf(err, err_cap,
                                     "Threads drift across incarnations on node %d (inc %d median %.1f > %s inc %d median %.1f)",
                                     node, incs[ik].id, mt, wt, first_inc_id, first_thr);
                            rc = 1;
                        }
                    }
                }
                if (rc == 0 && lives > 1) { /* and over its lives in the order of time */
                    size_t n_g = 0;
                    struct soak_sample_pt *gp = malloc(n_pw * sizeof *gp);
                    if (!gp)
                        die(2, "out of memory");
                    for (size_t k = 0; k < n_pw; k++)
                        if (all_pw[k].roles == roles)
                            gp[n_g++] = all_pw[k];
                    if (n_g >= 4 && soak_check_pt_windows(gp, n_g, node, -1, "cross-incarnation", 0.0, 0.0, 0.0, span_s, err,
                                                          err_cap) != 0)
                        rc = 1;
                    free(gp);
                }
            }
        }

        for (size_t ik = 0; ik < ninc; ik++)
            free(incs[ik].pts);
        free(incs);
        free(all_pw);
    }

    fclose(f);
    return rc;
}

static int soak_check_csv_file(const char *path)
{
    char err[512] = "";
    size_t n = 0;
    int apply_mut = !strcmp(soak_mutant, "leakseries");
    int rc = soak_check_csv_internal(path, apply_mut, &n, err, sizeof err);
    if (rc != 0) {
        fprintf(stderr, "jepsen-cluster: FAIL: soak resource check (%s): %s\n", path, err);
        return rc;
    }
    printf("jepsen-cluster: soak-check-csv ok (%zu samples in %s)\n", n, path);
    return 0;
}

static void soak_init_node_disks(int i)
{
    struct node *n = &nodes[i];
    if (mkdir(n->dir, 0755) != 0 && errno != EEXIST)
        die(2, "soak: mkdir %s: %s", n->dir, strerror(errno));
    const char *cls[3];
    int nd = 0;
    if (nn >= 21) {
        if (i == 0) {
            snprintf(n->role, sizeof n->role, "compute");
            cls[nd++] = "ssd";
        } else if (i <= 5) {
            snprintf(n->role, sizeof n->role, "both");
            cls[nd++] = "ssd";
            cls[nd++] = "hdd";
            cls[nd++] = "hdd";
        } else {
            snprintf(n->role, sizeof n->role, "storage");
            cls[nd++] = "hdd";
            cls[nd++] = "hdd";
        }
    } else if (nn >= 8) {
        if (i == 0) {
            snprintf(n->role, sizeof n->role, "compute");
            cls[nd++] = "ssd";
        } else if (i <= nn - 3) {
            snprintf(n->role, sizeof n->role, "both");
            cls[nd++] = "ssd";
            cls[nd++] = "hdd";
            cls[nd++] = "hdd";
        } else {
            snprintf(n->role, sizeof n->role, "storage");
            cls[nd++] = "hdd";
            cls[nd++] = "hdd";
        }
    } else {
        snprintf(n->role, sizeof n->role, "both");
        cls[nd++] = "ssd";
        cls[nd++] = "hdd";
        cls[nd++] = "hdd";
    }
    n->ndisks = nd;
    n->chunk[0][0] = n->chunk[1][0] = 0;
    int chunk_k = 0;
    for (int d = 0; d < nd; d++) {
        struct node_disk *dk = &n->disks[d];
        memset(dk, 0, sizeof *dk);
        snprintf(dk->cls, sizeof dk->cls, "%s", cls[d]);
        dk->is_fast = strcmp(dk->cls, "hdd") != 0;
        snprintf(dk->path, sizeof dk->path, "%s/disk%d", n->dir, d);
        if (mkdir(dk->path, 0755) != 0 && errno != EEXIST)
            die(2, "soak: mkdir %s: %s", dk->path, strerror(errno));
        r13_disk_init_cli(dk->path, dk->cls);
        disk_meta dm;
        if (disk_load(dk->path, &dm) != 0)
            die(2, "soak: disk_load %s failed", dk->path);
        memcpy(dk->store_id, dm.store_id, 16);
        chunk_oid_hex(dm.store_id, dk->hex);
        if (!dk->is_fast && chunk_k < 2)
            snprintf(n->chunk[chunk_k++], sizeof n->chunk[0], "%s", dk->path);
    }
    if (chunk_k == 0) {
        for (int d = 0; d < nd && chunk_k < 2; d++)
            snprintf(n->chunk[chunk_k++], sizeof n->chunk[0], "%s", n->disks[d].path);
    }
}

static void soak_wait_all_disks_registered(int timeout_ms)
{
    for (int64_t t0 = now_ms(); now_ms() - t0 < timeout_ms; usleep(200000)) {
        check_unexpected_exits();
        int rl = r9_find_raft_leader();
        if (rl < 0)
            rl = 0;
        struct view v;
        if (view_get(rl, &v, 2000) != 0)
            continue;
        int all_ok = 1;
        for (int i = 0; i < nn && all_ok; i++) {
            uint32_t nid = atomic_load(&nodes[i].id);
            const struct meta_member *mb = meta_member(&v.m, nid);
            if (!mb || mb->ndisks < (uint32_t)nodes[i].ndisks) {
                all_ok = 0;
                break;
            }
            for (int d = 0; d < nodes[i].ndisks; d++) {
                const struct meta_disk *dk = meta_member_disk(mb, nodes[i].disks[d].store_id);
                if (!dk || dk->state != META_STORE_UP) {
                    all_ok = 0;
                    break;
                }
            }
        }
        view_free(&v);
        if (all_ok)
            return;
    }
    die(1, "soak: not all configured disks registered META_STORE_UP within %d ms", timeout_ms);
}

static int soak_connect_vol_leader(struct soak_vol *sv, tsdbc **out)
{
    int lead = atomic_load(&sv->leader);
    struct view v;
    int rl = r9_find_raft_leader();
    if (rl < 0)
        rl = 0;
    if (view_get(rl, &v, 2000) == 0) {
        for (uint32_t k = 0; k < v.m.nvolumes; k++) {
            const struct meta_volume *mv = &v.m.volumes[k];
            if (strcmp(mv->name, sv->name) == 0 && mv->leader) {
                int l = idx_of_id(mv->leader);
                if (l >= 0) {
                    lead = l;
                    atomic_store(&sv->leader, l);
                }
                break;
            }
        }
        view_free(&v);
    }
    if (lead >= 0 && connect_node(lead, 1, out) == 0)
        return 0;
    for (int i = 0; i < nn; i++) {
        if (!nodes[i].dead_for_good && strcmp(nodes[i].role, "storage") != 0 && connect_node(i, 1, out) == 0)
            return 0;
    }
    return -1;
}

static void soak_add_vol(const char *name, uint8_t ec_k, uint8_t ec_m, uint8_t replicas)
{
    if (soak_nvols >= SOAK_MAX_VOLS)
        return;
    struct soak_vol *sv = &soak_vols[soak_nvols];
    memset(sv, 0, sizeof *sv);
    pthread_mutex_init(&sv->omu, NULL);
    snprintf(sv->name, sizeof sv->name, "%s", name);
    sv->ec_k = ec_k;
    sv->ec_m = ec_m;
    sv->replicas = ec_k ? (uint8_t)(ec_m + 1) : replicas;
    atomic_store(&sv->leader, -1);

    if (strcmp(name, "kvr") == 0) {
        sv->number = rep_number;
        atomic_store(&sv->leader, rep_leader);
        sv->nrep = rep_n;
        for (int r = 0; r < rep_n; r++)
            sv->rep_nodes[r] = rep_nodes[r];
    } else {
        uint8_t req[2 + META_NAME_MAX + 8];
        size_t rl = ec_k ? cluster_volume_add_ec_encode(name, 0, ec_k, ec_m, req)
                         : cluster_volume_add_encode(name, replicas, req);
        int op = ec_k ? CLUSTER_OP_VOLUME_ADD_EC : CLUSTER_OP_VOLUME_ADD;
        int rc = -1;
        for (int64_t t0 = now_ms(); now_ms() - t0 < 60000; usleep(250000)) {
            rc = admin_any(op, req, rl, 15000);
            if (rc == 0)
                break;
            if (rc != CLUSTER_ERR_FEW && rc != CLUSTER_ERR_NOTLEADER)
                break;
        }
        if (rc != 0)
            die(1, "soak: volume add %s (%u+%u / r%u) failed: %s", name, ec_k, ec_m, replicas, cluster_strerror(rc));
        for (int64_t t0 = now_ms(); atomic_load(&sv->leader) < 0; usleep(200000)) {
            if (now_ms() - t0 > 60000)
                die(1, "soak: volume %s did not open with a leader within 60 s", name);
            int rl_n = r9_find_raft_leader();
            struct view v;
            if (view_get(rl_n >= 0 ? rl_n : 0, &v, 2000) != 0)
                continue;
            for (uint32_t k = 0; k < v.m.nvolumes; k++) {
                const struct meta_volume *mv = &v.m.volumes[k];
                if (strcmp(mv->name, name) != 0 || !mv->leader || mv->nrep < sv->replicas)
                    continue;
                int ok = 1, lead = -1;
                for (uint32_t r = 0; r < mv->nrep && r < META_REPLICAS_MAX; r++) {
                    int ni = idx_of_id(mv->rep[r].node);
                    sv->rep_nodes[r] = ni;
                    ok &= (ni >= 0 && mv->rep[r].open_gen >= 1);
                    if (ni >= 0 && mv->rep[r].node == mv->leader)
                        lead = ni;
                }
                if (ok && lead >= 0) {
                    sv->number = mv->number;
                    sv->nrep = (int)mv->nrep;
                    atomic_store(&sv->leader, lead);
                }
            }
            view_free(&v);
        }
    }

    /* Create stream, bulk, and oracle series; apply short retention unless mutant=noretention. */
    int noret = !strcmp(soak_mutant, "noretention");
    for (int s = 0; s < SOAK_STREAM_SERIES + 3; s++) {
        char sname[96];
        if (s < SOAK_STREAM_SERIES)
            snprintf(sname, sizeof sname, "%s.s%d", sv->name, s);
        else if (s == SOAK_STREAM_SERIES)
            snprintf(sname, sizeof sname, "%s.bulk", sv->name);
        else if (s == SOAK_STREAM_SERIES + 1)
            snprintf(sname, sizeof sname, "%s.oracle", sv->name);
        else
            snprintf(sname, sizeof sname, "%s.arch", sv->name);

        tsdb_sid sid = 0;
        for (int64_t t0 = now_ms();; usleep(100000)) {
            tsdbc *c = NULL;
            int rc = soak_connect_vol_leader(sv, &c);
            if (rc == 0)
                rc = tsdbc_series_at(c, sname, sv->name, &sid);
            if (rc == 0 && !noret && s < SOAK_STREAM_SERIES + 1)
                rc = tsdbc_set_retention(c, sid, soak_retain_ms);
            if (c)
                tsdbc_close(c);
            if (rc == 0)
                break;
            if ((rc != TSDB_ERR_UNAVAILABLE && rc != TSDB_ERR_NOTFOUND && rc != TSDB_ERR_MOVED) || now_ms() - t0 > 30000)
                die(2, "soak: create series %s failed: %s", sname, tsdbc_strerror(rc));
        }
        if (s < SOAK_STREAM_SERIES)
            sv->sid_stream[s] = sid;
        else if (s == SOAK_STREAM_SERIES)
            sv->sid_bulk = sid;
        else if (s == SOAK_STREAM_SERIES + 1)
            sv->sid_oracle = sid;
        else
            sv->sid_arch = sid;
    }
    soak_nvols++;
    printf("jepsen-cluster: soak volume %s (number %" PRIu32 ", %s, leader node %d, retain %" PRId64 " ms%s)\n",
           sv->name, sv->number, ec_k ? "ec" : "replicas=3", atomic_load(&sv->leader), noret ? (int64_t)0 : soak_retain_ms,
           noret ? " [noretention mutant]" : "");
}

static void soak_setup_vols(void)
{
    int comp = 0, stor = 0;
    for (int i = 0; i < nn; i++) {
        if (strcmp(nodes[i].role, "storage") != 0)
            comp++;
        if (strcmp(nodes[i].role, "compute") != 0)
            stor++;
    }
    soak_add_vol("kvr", (uint8_t)want_ec_k, (uint8_t)want_ec_m, (uint8_t)rep_n);
    if (want_ec_k > 0 && comp >= 3)
        soak_add_vol("soak_r3", 0, 0, 3);
    if (ec_settles && !(want_ec_k == 4 && want_ec_m == 2) && stor >= 6 && comp >= 3)
        soak_add_vol("soak_4p2", 4, 2, 0);
    if (ec_settles && stor >= 10 && comp >= 3)
        soak_add_vol("soak_8p2", 8, 2, 0);
    if (ec_settles && stor >= 12 && comp >= 5)
        soak_add_vol("soak_8p4", 8, 4, 0);
    if (ec_settles && stor >= 20 && comp >= 5)
        soak_add_vol("soak_16p4", 16, 4, 0);
}

static void soak_oracle_verify_vol(int vi, int is_final)
{
    struct soak_vol *sv = &soak_vols[vi];
    tsdbc *c = NULL;
    if (soak_connect_vol_leader(sv, &c) != 0) {
        if (is_final) {
            snprintf(soak_oracle_msg, sizeof soak_oracle_msg, "cannot connect to leader of volume %s for final oracle read",
                     sv->name);
            atomic_fetch_add(&soak_oracle_bad, 1);
        }
        return;
    }

    /* Snapshot acked floor BEFORE querying server so concurrent writes finishing later cannot false-fail. */
    uint32_t acked_before[SOAK_ORACLE_KEYS];
    pthread_mutex_lock(&sv->omu);
    memcpy(acked_before, sv->o_acked, sizeof acked_before);
    pthread_mutex_unlock(&sv->omu);

    tsdbc_set_timeout(c, 5000);
    tsdb_points p;
    memset(&p, 0, sizeof p);
    int rc = tsdbc_query_points(c, sv->sid_oracle, soak_oracle_base_ts, soak_oracle_base_ts + SOAK_ORACLE_KEYS, &p);
    tsdbc_close(c);
    if (rc != 0) {
        if (is_final) {
            snprintf(soak_oracle_msg, sizeof soak_oracle_msg, "final oracle query on %s failed: %s", sv->name,
                     tsdbc_strerror(rc));
            atomic_fetch_add(&soak_oracle_bad, 1);
        }
        return;
    }
    uint32_t seen[SOAK_ORACLE_KEYS] = {0};
    for (size_t i = 0; i < p.n; i++) {
        int64_t off = p.ts[i] - soak_oracle_base_ts;
        if (off >= 0 && off < SOAK_ORACLE_KEYS && !isnan(p.values[i]))
            seen[off] = (uint32_t)p.values[i];
    }
    free(p.ts);
    free(p.values);

    /* Snapshot inflight/acked ceiling AFTER querying server. */
    pthread_mutex_lock(&sv->omu);
    for (int k = 0; k < SOAK_ORACLE_KEYS; k++) {
        if (acked_before[k] > 0 && seen[k] < acked_before[k]) {
            if (atomic_fetch_add(&soak_oracle_bad, 1) == 0)
                snprintf(soak_oracle_msg, sizeof soak_oracle_msg,
                         "soak oracle lost write on %s key %d: acked %" PRIu32 ", read %" PRIu32,
                         sv->name, k, acked_before[k], seen[k]);
        }
        uint32_t ceiling = sv->o_inflight[k] > sv->o_acked[k] ? sv->o_inflight[k] : sv->o_acked[k];
        if (seen[k] > ceiling) {
            if (atomic_fetch_add(&soak_oracle_bad, 1) == 0)
                snprintf(soak_oracle_msg, sizeof soak_oracle_msg,
                         "soak oracle corrupt value on %s key %d: read %" PRIu32 " > max issued %" PRIu32,
                         sv->name, k, seen[k], ceiling);
        }
    }
    pthread_mutex_unlock(&sv->omu);
    atomic_fetch_add(&soak_oracle_checks, 1);
}

/* ---- the rows check (design §10.5: queries checked against an oracle) ----
 * The oracle above is 32 keys. Everything else the worker writes is checked here: the values of the stream, bulk and
 * arch series are functions of (seed, series, ts), so a read can say which write a row came from, and the worker keeps
 * what it did (soak_rec). A row of a series at a ts may be, by what the worker did to it in order: an acknowledged
 * operation sets what it leaves (absent, F, R) for certain; one that failed or is still in flight may have been
 * applied, now or later, and only widens what is allowed. Acknowledged rows must be there, deleted ones absent, and a
 * row of any other value, or one nobody wrote, is a violation. Windows lie above the retention cutoff (and above what a
 * forward clock jump may have moved it to) and below now, so that nothing later in the run can touch them. */
#define SB_ABSENT 1
#define SB_F 2
#define SB_R 4

/* F is what an insert writes, R what a replace puts in its place; idx 0..15 stream, 16 bulk, 17 arch. */
static float soak_val(int idx, int64_t ts, int replaced)
{
    uint64_t h = mix(seed * 0x9E3779B97F4A7C15ULL + (uint64_t)idx * 7919u + (uint64_t)ts * 0xC2B2AE3D27D4EB4FULL);
    return replaced ? (float)(10000 + h % 7919) : (float)(1.0 + (double)(h % 10000) * 0.01);
}

static uint64_t soak_rec_begin(struct soak_vol *sv, int kind, int64_t lo, int64_t hi)
{
    pthread_mutex_lock(&sv->omu);
    if (!sv->rec && !(sv->rec = calloc(SOAK_REC_MAX, sizeof *sv->rec)))
        die(2, "out of memory");
    uint64_t at = sv->nrec++;
    struct soak_rec *r = &sv->rec[at % SOAK_REC_MAX];
    if (at >= SOAK_REC_MAX && r->hi > sv->rec_lost_ts)
        sv->rec_lost_ts = r->hi;
    r->lo = lo;
    r->hi = hi;
    r->kind = (uint8_t)kind;
    r->state = SS_INFLIGHT;
    pthread_mutex_unlock(&sv->omu);
    return at;
}

static void soak_rec_end(struct soak_vol *sv, uint64_t at, int ok)
{
    pthread_mutex_lock(&sv->omu);
    if (sv->nrec - at <= SOAK_REC_MAX)
        sv->rec[at % SOAK_REC_MAX].state = ok ? SS_ACKED : SS_FAILED;
    pthread_mutex_unlock(&sv->omu);
}

static void soak_rows_fail(const char *fmt, ...) __attribute__((format(printf, 1, 2)));
static void soak_rows_fail(const char *fmt, ...)
{
    if (atomic_fetch_add(&soak_oracle_bad, 1) != 0)
        return;
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(soak_oracle_msg, sizeof soak_oracle_msg, fmt, ap);
    va_end(ap);
}

/* Compares what the server returned for [w0, w0 + W) with what the series may hold; S is what acknowledged operations
 * left, E what the others may have. 0 ok, 1 violation (reported), -1 the read failed. */
static int soak_rows_compare(tsdbc *c, const char *vol, int idx, tsdb_sid sid, int64_t w0, int64_t W, const uint8_t *S,
                             const uint8_t *E, uint64_t *must)
{
    tsdbc_set_timeout(c, 15000);
    tsdb_points p;
    memset(&p, 0, sizeof p);
    int rc = tsdbc_query_points(c, sid, w0, w0 + W, &p);
    if (rc != 0)
        return -1;
    /* Retention moved while the window was picked, the leader looked for and 17 series read (each read may retry through a
     * failover): a row below the cutoff as it stands now may have expired since the window was chosen, so only rows at or
     * above the cutoff of THIS moment (the later of the wall clock and what a forward clock jump moved it to) must be there.
     * No margin is tuned against it: whatever the margin, a read can take longer. */
    int64_t clk_after = soak_wall_ms();
    if (atomic_load(&soak_clock_ceiling_ms) > clk_after)
        clk_after = atomic_load(&soak_clock_ceiling_ms);
    int64_t must_from = clk_after - soak_retain_ms + SOAK_ROWS_SKEW_MS;
    uint8_t *seen = calloc((size_t)W, 1);
    if (!seen)
        die(2, "out of memory");
    int bad = 0;
    for (size_t i = 0; i < p.n && !bad; i++) {
        int64_t k = p.ts[i] - w0;
        if (k < 0 || k >= W || seen[k]) {
            soak_rows_fail("soak rows check on %s series %d: row at ts %" PRId64 " outside the window or twice", vol, idx,
                           p.ts[i]);
            bad = 1;
            break;
        }
        seen[k] = 1;
        float v = (float)p.values[i];
        int bit = v == soak_val(idx, p.ts[i], 0) ? SB_F : v == soak_val(idx, p.ts[i], 1) ? SB_R : 0;
        if (!bit) {
            soak_rows_fail("soak rows check on %s series %d: wrong value %g at ts %" PRId64 " (a row nobody wrote)", vol, idx,
                           (double)p.values[i], p.ts[i]);
            bad = 1;
        } else if (!((S[k] | E[k]) & bit)) {
            soak_rows_fail("soak rows check on %s series %d: %s at ts %" PRId64 " that the operations on it rule out", vol,
                           idx, bit == SB_F ? "row" : "replaced row", p.ts[i]);
            bad = 1;
        }
    }
    for (int64_t k = 0; k < W && !bad; k++) {
        if ((S[k] | E[k]) & SB_ABSENT)
            continue;
        if (w0 + k < must_from) /* maybe expired by now: neither required nor wrong */
            continue;
        if (!seen[k]) {
            /* a hole above the oldest row that came back is a lost write; missing rows below it only, up to an age, are an
             * expiry that came too early: say which */
            int64_t first = 0, nmiss = 0, holes = 0;
            while (first < W && !seen[first])
                first++;
            for (int64_t j = k; j < W; j++)
                if (!((S[j] | E[j]) & SB_ABSENT) && w0 + j >= must_from && !seen[j]) {
                    nmiss++;
                    holes += j > first;
                }
            soak_rows_fail("soak rows check on %s: acked row missing: series %d ts %" PRId64 " (window %" PRId64 " + %" PRId64
                           " ms; %" PRId64 " missing, %" PRId64 " of them above the oldest row returned, which was %" PRId64
                           " ms old after the read; retention %" PRId64 " ms)", vol, idx, w0 + k, w0, W, nmiss, holes,
                           first < W ? clk_after - (w0 + first) : (int64_t)-1, soak_retain_ms);
            bad = 1;
        } else {
            (*must)++;
        }
    }
    free(seen);
    free(p.ts);
    free(p.values);
    return bad;
}

static int soak_rows_effect(int kind)
{
    return kind == SR_DELETE ? SB_ABSENT : kind == SR_REPLACE ? SB_R : SB_F;
}

/* One window of one volume: the records are taken first (under omu) and the read follows, so whatever the worker does in
 * between is above the window; operations in flight at the cut are "may have been applied". */
static int soak_rows_window(struct soak_vol *sv, tsdbc *c, int64_t w0, int64_t W, struct soak_rec *snap)
{
    uint64_t first, n;
    if (!strcmp(soak_mutant, "smallring")) /* honest: the worker goes on while the caller looks for the leader */
        usleep(400000);
    pthread_mutex_lock(&sv->omu);
    first = sv->nrec > SOAK_REC_MAX ? sv->nrec - SOAK_REC_MAX : 0;
    n = sv->nrec - first;
    for (uint64_t i = 0; i < n; i++)
        snap[i] = sv->rec[(first + i) % SOAK_REC_MAX];
    int64_t floor_ts = sv->tick_floor; /* the same cut as the records: what the worker issues from now on lies above it */
    int64_t lost_ts = sv->rec_lost_ts; /* and what the ring has forgotten: the caller's window may have begun above it, but
                                        * the ring went on while it looked for the leader (and, at the end, read the
                                        * windows before this one), and a forgotten insert reads as a row nobody wrote */
    pthread_mutex_unlock(&sv->omu);
    if (!strcmp(soak_mutant, "nowindow")) /* planted: the check never reads, the coverage floor must say so */
        return 2;
    if (w0 <= lost_ts) {
        W -= lost_ts + 1 - w0;
        w0 = lost_ts + 1;
    }
    if (floor_ts > 0 && w0 + W > floor_ts)
        W = floor_ts - w0;
    if (W < 1)
        return 2;
    if (strstr(soak_mutant, "slowread")) /* honest: the worker goes on between the cut and the first read */
        usleep((SOAK_ROWS_SKEW_MS + 400) * 1000); /* past the skew too, or nothing of the window expires meanwhile */

    const int nser = SOAK_STREAM_SERIES + 1; /* 16 stream + the bulk */
    uint8_t *S = malloc((size_t)nser * (size_t)W), *E = calloc((size_t)nser, (size_t)W);
    if (!S || !E)
        die(2, "out of memory");
    memset(S, SB_ABSENT, (size_t)nser * (size_t)W);
    for (uint64_t i = 0; i < n; i++) {
        const struct soak_rec *r = &snap[i];
        int64_t a = r->lo > w0 ? r->lo : w0, b = r->hi < w0 + W ? r->hi : w0 + W;
        if (a >= b)
            continue;
        int bit = soak_rows_effect(r->kind);
        int s0 = 0, s1 = SOAK_STREAM_SERIES;
        if (r->kind == SR_BULK)
            s0 = SOAK_STREAM_SERIES, s1 = nser;
        else if (r->kind == SR_DELETE)
            s1 = 1;
        else if (r->kind == SR_REPLACE)
            s0 = 1, s1 = 2;
        for (int s = s0; s < s1; s++)
            for (int64_t t = a; t < b; t++) {
                if (r->state == SS_ACKED)
                    S[(size_t)s * (size_t)W + (size_t)(t - w0)] = (uint8_t)bit;
                else
                    E[(size_t)s * (size_t)W + (size_t)(t - w0)] |= (uint8_t)bit;
            }
    }
    int rc = 0;
    uint64_t must = 0;
    for (int s = 0; s < nser && rc == 0; s++) {
        tsdb_sid sid = s < SOAK_STREAM_SERIES ? sv->sid_stream[s] : sv->sid_bulk;
        rc = soak_rows_compare(c, sv->name, s, sid, w0, W, S + (size_t)s * (size_t)W, E + (size_t)s * (size_t)W, &must);
    }
    free(S);
    free(E);
    atomic_fetch_add(&soak_rows_rows, must);
    return rc;
}

static void soak_rows_verify_vol(int vi, int is_final)
{
    struct soak_vol *sv = &soak_vols[vi];
    int64_t now_w = soak_wall_ms();
    int64_t clk = now_w > atomic_load(&soak_clock_ceiling_ms) ? now_w : atomic_load(&soak_clock_ceiling_ms);
    int64_t margin = soak_retain_ms / 10 < SOAK_ROWS_MARGIN_MS ? soak_retain_ms / 10 : SOAK_ROWS_MARGIN_MS;
    if (margin < SOAK_ROWS_SKEW_MS) /* soak_rows_compare requires no row below that */
        margin = SOAK_ROWS_SKEW_MS;
    int64_t lo = clk - soak_retain_ms + margin;
    int64_t hi = is_final ? now_w : now_w - SOAK_ROWS_LAG_MS;
    pthread_mutex_lock(&sv->omu);
    if (lo <= sv->rec_lost_ts) /* where to look; what counts is what is forgotten by the time the records are taken */
        lo = sv->rec_lost_ts + 1;
    pthread_mutex_unlock(&sv->omu);
    if (hi - lo < 500) {
        atomic_fetch_add(&soak_rows_skipped, 1);
        atomic_fetch_add(&sv->rows_skipped, 1);
        return;
    }
    struct soak_rec *snap = malloc(SOAK_REC_MAX * sizeof *snap);
    if (!snap)
        die(2, "out of memory");
    tsdbc *c = NULL;
    int rc = soak_connect_vol_leader(sv, &c);
    if (rc == 0) {
        if (is_final) {
            for (int64_t w0 = lo; w0 < hi && (rc == 0 || rc == 2); w0 += 60000)
                rc = soak_rows_window(sv, c, w0, hi - w0 < 60000 ? hi - w0 : 60000, snap);
        } else {
            int64_t W = hi - lo < 20000 ? hi - lo : 20000;
            int64_t span = hi - lo - W;
            int64_t w0 = lo + (span > 0 ? (int64_t)(mix((uint64_t)now_ms() + (uint64_t)vi) % (uint64_t)span) : 0);
            rc = soak_rows_window(sv, c, w0, W, snap);
        }
        tsdbc_close(c);
    }
    free(snap);
    if (rc < 0 && is_final)
        soak_rows_fail("final rows check on %s: cannot read the volume", sv->name);
    else if (rc < 0 || rc == 2) {
        atomic_fetch_add(&soak_rows_skipped, 1); /* an outage of the moment: the next sample reads again */
        atomic_fetch_add(&sv->rows_skipped, 1);
    } else if (rc == 0) {
        atomic_fetch_add(&soak_rows_checks, 1);
        atomic_fetch_add(&sv->rows_checks, 1);
    }
}

/* The arch series has no retention and is written once, before the worker starts: 4,000 rows 20 ms apart from the start
 * of the run on (80 s: partitions that settle and merge, are scrubbed, moved, backed up; never a day old, which the
 * settle backlog bound would count as a backlog), a range deleted and one row replaced.
 * It is read back whole by every sample, at the end and in the restore comparison (the stream rows are gone by
 * retention long before a backup is restored). */
static int soak_arch_row(int i, float *val)
{
    if (i >= 1800 && i < 1900)
        return 0;
    *val = soak_val(SOAK_STREAM_SERIES + 1, soak_arch_base_ts + (int64_t)i * SOAK_ARCH_STEP_MS, i == 2500);
    return 1;
}

static void soak_arch_load(struct soak_vol *sv)
{
    int64_t ts[500];
    float v[500];
    tsdbc *c = NULL;
    int rc = 0;
    int64_t t0 = now_ms();
    for (int i = 0; i < SOAK_ARCH_ROWS;) {
        if (!c && (rc = soak_connect_vol_leader(sv, &c)) != 0) {
            if (now_ms() - t0 > 60000)
                die(2, "soak: arch load on %s: no leader: %s", sv->name, tsdbc_strerror(rc));
            usleep(200000);
            continue;
        }
        int n = 0;
        for (; n < 500 && i + n < SOAK_ARCH_ROWS; n++) {
            ts[n] = soak_arch_base_ts + (int64_t)(i + n) * SOAK_ARCH_STEP_MS;
            v[n] = soak_val(SOAK_STREAM_SERIES + 1, ts[n], 0);
        }
        rc = tsdbc_insert_series(c, sv->sid_arch, ts, v, (size_t)n);
        if (rc != 0) {
            tsdbc_close(c);
            c = NULL;
            if (now_ms() - t0 > 60000)
                die(2, "soak: arch load on %s failed: %s", sv->name, tsdbc_strerror(rc));
            usleep(200000);
            continue;
        }
        i += n;
    }
    if (!c && soak_connect_vol_leader(sv, &c) != 0)
        die(2, "soak: arch load on %s: no leader", sv->name);
    int64_t d0 = soak_arch_base_ts + 1800LL * SOAK_ARCH_STEP_MS, d1 = soak_arch_base_ts + 1900LL * SOAK_ARCH_STEP_MS;
    if ((rc = tsdbc_delete_range(c, sv->sid_arch, d0, d1)) != 0)
        die(2, "soak: arch delete on %s failed: %s", sv->name, tsdbc_strerror(rc));
    int64_t rts = soak_arch_base_ts + 2500LL * SOAK_ARCH_STEP_MS;
    float rv = soak_val(SOAK_STREAM_SERIES + 1, rts, 1);
    tsdb_values rtv = {TSDB_FLOAT32, &rv, NULL};
    if ((rc = tsdbc_replace_range(c, sv->sid_arch, rts, rts + 1, &rts, &rtv, 1)) != 0)
        die(2, "soak: arch replace on %s failed: %s", sv->name, tsdbc_strerror(rc));
    tsdbc_close(c);
}

/* 0 all rows as written, 1 a violation (err says which), -1 the read failed. Counts the rows it saw as right. */
static int soak_arch_verify(tsdbc *c, tsdb_sid sid, const char *vol, char *err, size_t cap, uint64_t *rows)
{
    tsdbc_set_timeout(c, 15000);
    tsdb_points p;
    memset(&p, 0, sizeof p);
    int rc = tsdbc_query_points(c, sid, soak_arch_base_ts, soak_arch_base_ts + (int64_t)SOAK_ARCH_ROWS * SOAK_ARCH_STEP_MS,
                                &p);
    if (rc != 0)
        return -1;
    size_t k = 0;
    int bad = 0;
    for (int i = 0; i < SOAK_ARCH_ROWS && !bad; i++) {
        float want;
        int64_t ts = soak_arch_base_ts + (int64_t)i * SOAK_ARCH_STEP_MS;
        if (!soak_arch_row(i, &want)) {
            if (k < p.n && p.ts[k] == ts) {
                snprintf(err, cap, "arch series of %s: deleted row at ts %" PRId64 " is back", vol, ts);
                bad = 1;
            }
            continue;
        }
        if (k >= p.n || p.ts[k] != ts) {
            snprintf(err, cap, "arch series of %s: acked row missing at ts %" PRId64 " (row %d of %d)", vol, ts, i,
                     SOAK_ARCH_ROWS);
            bad = 1;
        } else if ((float)p.values[k] != want) {
            snprintf(err, cap, "arch series of %s: wrong value %g at ts %" PRId64 ", wanted %g", vol, (double)p.values[k], ts,
                     (double)want);
            bad = 1;
        } else {
            k++;
            (*rows)++;
        }
    }
    if (!bad && k != p.n) {
        snprintf(err, cap, "arch series of %s: %zu rows nobody wrote", vol, p.n - k);
        bad = 1;
    }
    free(p.ts);
    free(p.values);
    return bad;
}

static void soak_arch_verify_vol(int vi, int is_final)
{
    struct soak_vol *sv = &soak_vols[vi];
    tsdbc *c = NULL;
    char err[256] = "";
    uint64_t rows = 0;
    int rc = soak_connect_vol_leader(sv, &c) == 0 ? soak_arch_verify(c, sv->sid_arch, sv->name, err, sizeof err, &rows) : -1;
    if (c)
        tsdbc_close(c);
    if (rc == 1)
        soak_rows_fail("soak %s", err);
    else if (rc < 0 && is_final)
        soak_rows_fail("final arch check on %s: cannot read the volume", sv->name);
    else if (rc == 0)
        atomic_fetch_add(&soak_rows_rows, rows);
}

static void soak_verify_vol(int vi, int is_final)
{
    soak_oracle_verify_vol(vi, is_final);
    soak_rows_verify_vol(vi, is_final);
    soak_arch_verify_vol(vi, is_final);
}

static void soak_tick_floor(struct soak_vol *sv, int64_t floor_ts)
{
    pthread_mutex_lock(&sv->omu);
    sv->tick_floor = floor_ts;
    pthread_mutex_unlock(&sv->omu);
}

static void *soak_ingest_worker(void *arg)
{
    int vi = (int)(intptr_t)arg;
    struct soak_vol *sv = &soak_vols[vi];
    int nvols = soak_nvols > 0 ? soak_nvols : 1;
    int per_vol_rate = soak_rate / nvols;
    if (per_vol_rate < 100)
        per_vol_rate = 100;
    size_t batch = (size_t)(per_vol_rate / 10);
    if (batch < 16)
        batch = 16;
    if (batch > 1200)
        batch = 1200;

    tsdb_sid *sids = malloc(batch * sizeof *sids);
    int64_t *ts = malloc(batch * sizeof *ts);
    float *val = malloc(batch * sizeof *val);
    int64_t *bts = malloc(512 * sizeof *bts);
    float *bval = malloc(512 * sizeof *bval);
    if (!sids || !ts || !val || !bts || !bval)
        die(2, "out of memory");

    const int lost_mut = !strcmp(soak_mutant, "lostwrite");

    tsdbc *c = NULL;
    int64_t last_stream_ts = 0, last_bulk_ts = 0;
    uint64_t tick = 0;
    int lost_planted = 0;

    while (atomic_load(&soak_run)) {
        soak_tick_floor(sv, 0); /* the tick before is over (it may have left by a continue) */
        if (!c && soak_connect_vol_leader(sv, &c) != 0) {
            usleep(50000);
            continue;
        }
        int64_t now_w = soak_wall_ms();
        /* This tick issues rows from now_w - 600 up (the bulk insert from now_w - 511, the delete at now_w - 300, the
         * replace at now_w - 150), and any of those calls may block for seconds (a failover, the client's retries):
         * the rows check must not read a window that reaches below that floor while the tick is still going to write
         * there, so the floor is published (soak_tick_floor) and the verifier caps its window at it. */
        soak_tick_floor(sv, now_w - 600);
        /* 1. Steady mixed sensor insert across SOAK_STREAM_SERIES with unique (series, ts) <= now_w. */
        size_t max_slots = SOAK_STREAM_SERIES * 80;
        size_t n = batch <= max_slots ? batch : max_slots;
        int64_t t_base = now_w - 79;
        if (t_base <= last_stream_ts)
            t_base = last_stream_ts + 1;
        size_t actual_n = 0;
        /* Whole timestamps only (every stream series at each ts of [t_base, t_base + k)), with the values of
         * soak_val: the rows check knows what a read must return. */
        for (size_t j = 0; j < n - n % SOAK_STREAM_SERIES; j++) {
            int64_t t_row = t_base + (int64_t)(j / SOAK_STREAM_SERIES);
            if (t_row > now_w)
                break;
            sids[actual_n] = sv->sid_stream[j % SOAK_STREAM_SERIES];
            ts[actual_n] = t_row;
            val[actual_n] = soak_val((int)(j % SOAK_STREAM_SERIES), t_row, 0);
            actual_n++;
        }
        int rc = 0;
        if (actual_n > 0) {
            uint64_t rec = soak_rec_begin(sv, SR_STREAM, ts[0], ts[actual_n - 1] + 1);
            rc = tsdbc_insert(c, sids, ts, val, actual_n);
            if (strstr(soak_mutant, "slowwrite")) /* honest: a write that comes back late, the rest of the tick after it */
                usleep(2500000);
            soak_rec_end(sv, rec, rc == 0);
            if (rc == 0) {
                last_stream_ts = ts[actual_n - 1];
                atomic_fetch_add(&sv->ingested_rows, actual_n);
                atomic_fetch_add(&sv->ingested_bytes, actual_n * 12ULL);
            } else {
                tsdbc_close(c);
                c = NULL;
                usleep(30000);
                continue;
            }
        }

        /* 2. Periodic large insert (>= 500 rows), delete, and replace (every 6th tick ~600 ms). */
        if (tick % 6 == 0) {
            int64_t b0 = now_w - 511;
            if (b0 <= last_bulk_ts)
                b0 = last_bulk_ts + 1;
            size_t bn = 0;
            for (int64_t bt = b0; bt <= now_w && bn < 512; bt++) {
                bts[bn] = bt;
                bval[bn] = soak_val(SOAK_STREAM_SERIES, bt, 0);
                bn++;
            }
            if (bn >= 500) {
                uint64_t brec = soak_rec_begin(sv, SR_BULK, bts[0], bts[bn - 1] + 1);
                int brc = tsdbc_insert_series(c, sv->sid_bulk, bts, bval, bn);
                soak_rec_end(sv, brec, brc == 0);
                if (brc == 0) {
                    last_bulk_ts = bts[bn - 1];
                    atomic_fetch_add(&sv->ingested_rows, bn);
                    atomic_fetch_add(&sv->ingested_bytes, bn * 12ULL);
                    atomic_fetch_add(&sv->bulk_ok, 1);
                }
            }
            uint64_t drec = soak_rec_begin(sv, SR_DELETE, now_w - 300, now_w - 250);
            int drc = tsdbc_delete_range(c, sv->sid_stream[0], now_w - 300, now_w - 250);
            soak_rec_end(sv, drec, drc == 0);
            if (drc == 0)
                atomic_fetch_add(&sv->deletes_ok, 1);
            int64_t rts = now_w - 150;
            float rval = soak_val(1, rts, 1);
            tsdb_values rtv = {TSDB_FLOAT32, &rval, NULL};
            uint64_t rrec = soak_rec_begin(sv, SR_REPLACE, rts, rts + 1);
            int rrc = tsdbc_replace_range(c, sv->sid_stream[1], rts, rts + 1, &rts, &rtv, 1);
            soak_rec_end(sv, rrec, rrc == 0);
            if (rrc == 0)
                atomic_fetch_add(&sv->replaces_ok, 1);
        }

        /* 3. Oracle update on sid_oracle (keys 0..SOAK_ORACLE_KEYS-1). */
        if (tick % 2 == 0) {
            int ok_key = (int)((tick / 2) % SOAK_ORACLE_KEYS);
            int64_t ots = soak_oracle_base_ts + (int64_t)ok_key;
            pthread_mutex_lock(&sv->omu);
            uint32_t seq = ++sv->o_seq;
            if (seq > sv->o_inflight[ok_key])
                sv->o_inflight[ok_key] = seq;
            pthread_mutex_unlock(&sv->omu);

            /* Planted mutant `lostwrite`: advance acked floor on key without sending to server, so real read detects loss. */
            if (lost_mut && vi == 0 && !lost_planted && seq >= 10) {
                lost_planted = 1;
                pthread_mutex_lock(&sv->omu);
                if (seq > sv->o_acked[ok_key])
                    sv->o_acked[ok_key] = seq;
                pthread_mutex_unlock(&sv->omu);
            } else {
                float oval = (float)seq;
                tsdb_values otv = {TSDB_FLOAT32, &oval, NULL};
                int orc = tsdbc_replace_range(c, sv->sid_oracle, ots, ots + 1, &ots, &otv, 1);
                if (orc == 0) {
                    pthread_mutex_lock(&sv->omu);
                    if (seq > sv->o_acked[ok_key])
                        sv->o_acked[ok_key] = seq;
                    pthread_mutex_unlock(&sv->omu);
                } else {
                    tsdbc_close(c);
                    c = NULL;
                }
            }
        }
        tick++;
        soak_tick_floor(sv, 0);
        usleep(100000);
    }
    soak_tick_floor(sv, 0);
    if (c)
        tsdbc_close(c);
    free(sids);
    free(ts);
    free(val);
    free(bts);
    free(bval);
    return NULL;
}

struct soak_node_metrics {
    int ok, div;
    uint64_t vol_disk_bytes[SOAK_MAX_VOLS];
    uint64_t vol_partitions[SOAK_MAX_VOLS];
    uint64_t chunk_bytes;
    uint64_t max_settle_keys;
    uint64_t max_settle_oldest_s;
    uint64_t max_young_scrub_s;
    uint64_t max_chunk_scrub_s;
};

static int soak_extract_vol_from_path(const char *line)
{
    const char *p = strstr(line, "path=\"");
    if (!p)
        return -1;
    p += 6;
    const char *q = strchr(p, '"');
    if (!q)
        return -1;
    const char *last_v = NULL;
    for (const char *s = p; s + 1 < q; s++) {
        if (*s == '/' && s[1] == 'v' && s[2] >= '0' && s[2] <= '9')
            last_v = s + 2;
    }
    if (!last_v)
        return -1;
    uint32_t vnum = (uint32_t)strtoul(last_v, NULL, 10);
    for (int vi = 0; vi < soak_nvols; vi++)
        if (soak_vols[vi].number == vnum)
            return vi;
    return -1;
}

static void soak_parse_metric_line(const char *line, struct soak_node_metrics *out)
{
    uint64_t v = 0;
    if (!strncmp(line, "tsdb_volume_diverged{", 21)) {
        if (r12_tail_u64(line, &v) && v == 1)
            out->div = 1;
    } else if (!strncmp(line, "tsdb_disk_bytes{", 16) && strstr(line, "path=\"")) {
        int vi = soak_extract_vol_from_path(line);
        if (vi >= 0 && r12_tail_u64(line, &v) && v > out->vol_disk_bytes[vi])
            out->vol_disk_bytes[vi] = v;
    } else if (!strncmp(line, "tsdb_disk_bytes{", 16) && strstr(line, "use=\"chunks\"")) {
        if (r12_tail_u64(line, &v))
            out->chunk_bytes += v;
    } else if (!strncmp(line, "tsdb_partitions{", 16) && strstr(line, "path=\"")) {
        int vi = soak_extract_vol_from_path(line);
        if (vi >= 0 && r12_tail_u64(line, &v) && v > out->vol_partitions[vi])
            out->vol_partitions[vi] = v;
    } else if (!strncmp(line, "tsdb_settle_backlog_keys{", 25)) {
        if (r12_tail_u64(line, &v) && v > out->max_settle_keys)
            out->max_settle_keys = v;
    } else if (!strncmp(line, "tsdb_settle_backlog_oldest_seconds{", 35)) {
        if (r12_tail_u64(line, &v) && v > out->max_settle_oldest_s)
            out->max_settle_oldest_s = v;
    } else if (!strncmp(line, "tsdb_young_scrub_age_seconds{", 29)) {
        if (r12_tail_u64(line, &v) && v > out->max_young_scrub_s)
            out->max_young_scrub_s = v;
    } else if (!strncmp(line, "tsdb_chunk_scrub_age_seconds{", 29)) {
        if (r12_tail_u64(line, &v) && v > out->max_chunk_scrub_s)
            out->max_chunk_scrub_s = v;
    }
}

static void soak_scrape_node(pid_t pid, int port, struct soak_node_metrics *out)
{
    memset(out, 0, sizeof *out);
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0)
        return;
    struct timeval tv = {1, 0};
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
    setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof tv);
    struct sockaddr_in a = {.sin_family = AF_INET, .sin_port = htons((uint16_t)port)};
    a.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    static const char rq[] = "GET /metrics HTTP/1.0\r\n\r\n";
    if (connect(fd, (struct sockaddr *)&a, sizeof a) != 0 || !th_owns_port(pid, port) ||
        write(fd, rq, sizeof rq - 1) != (ssize_t)(sizeof rq - 1)) {
        close(fd);
        return;
    }
    char chunk[4096], line[512];
    size_t ln = 0;
    int skipping = 0, got = 0;
    for (ssize_t r; (r = read(fd, chunk, sizeof chunk)) > 0;) {
        got = 1;
        for (ssize_t k = 0; k < r; k++) {
            if (chunk[k] != '\n') {
                if (ln + 1 < sizeof line)
                    line[ln++] = chunk[k];
                else
                    skipping = 1;
                continue;
            }
            if (ln > 0 && line[ln - 1] == '\r')
                ln--;
            line[ln] = 0;
            if (!skipping && ln > 0)
                soak_parse_metric_line(line, out);
            ln = 0;
            skipping = 0;
        }
    }
    close(fd);
    out->ok = got;
}

static int64_t soak_disk_warmup_s(void)
{
    int64_t w = (soak_retain_ms + 2 * soak_partition_ms) / 1000;
    return w < 4 ? 4 : w;
}

/* Who leads each of the soak's volumes and the metadata group, as nodes, from the first server that answers (-1: nobody
 * known). A role held for less than one sample is not seen, and costs little. */
static void soak_leads(int vol_lead[SOAK_MAX_VOLS], int *raft_lead)
{
    for (int vi = 0; vi < SOAK_MAX_VOLS; vi++)
        vol_lead[vi] = -1;
    *raft_lead = r9_find_raft_leader();
    for (int k = 0; k < nn; k++) {
        const int i = *raft_lead >= 0 ? (*raft_lead + k) % nn : k;
        pid_t pid;
        struct view v;
        node_snap(i, &pid, NULL, NULL);
        if (pid <= 0 || node_paused(i) || view_get(i, &v, 2000) != 0)
            continue;
        for (uint32_t m = 0; m < v.m.nvolumes; m++)
            for (int vi = 0; vi < soak_nvols; vi++)
                if (v.m.volumes[m].number == soak_vols[vi].number)
                    vol_lead[vi] = node_by_id(v.m.volumes[m].leader);
        view_free(&v);
        return;
    }
}

/* the roles server i has had since its life `inc` began: bit vi a replica of volume vi, bit 8 + vi its lead, bit 16 the lead of
 * the metadata group (control thread only) */
static unsigned soak_roles_of(int i, int inc, const int vol_lead[SOAK_MAX_VOLS], int raft_lead)
{
    static unsigned had[MAXN];
    static int of_inc[MAXN];
    if (of_inc[i] != inc)
        of_inc[i] = inc, had[i] = 0;
    for (int vi = 0; vi < soak_nvols; vi++) {
        char vd[PATH_MAX + 64];
        struct stat vsb;
        node_vol_dir(i, soak_vols[vi].number, vd, sizeof vd);
        if (stat(vd, &vsb) == 0)
            had[i] |= 1u << vi;
        if (vol_lead[vi] == i)
            had[i] |= 1u << (8 + vi);
    }
    if (raft_lead == i)
        had[i] |= 1u << 16;
    return had[i];
}

static void soak_sample_once(void)
{
    int64_t ts_s = (now_ms() - soak_t0_ms) / 1000;
    int vol_lead[SOAK_MAX_VOLS], raft_lead;
    soak_leads(vol_lead, &raft_lead);

    /* 1. Sample /proc/<pid>/status + /proc/<pid>/fd and stream directly to resources.csv (O(1) RAM). */
    for (int i = 0; i < nn; i++) {
        if (nodes[i].dead_for_good)
            continue;
        pid_t pid;
        int inc;
        int64_t proc_ns;
        pthread_mutex_lock(&tbl_mu);
        pid = nodes[i].pid;
        inc = nodes[i].starts;
        proc_ns = nodes[i].proc_ns;
        int paused = nodes[i].paused;
        pthread_mutex_unlock(&tbl_mu);
        if (pid <= 0 || paused)
            continue;
        uint64_t rss_kb = 0;
        unsigned threads = 0;
        if (proc_status_rss_threads(pid, &rss_kb, &threads) != 0)
            continue;
        unsigned fds = proc_count_fds(pid), roles = soak_roles_of(i, inc, vol_lead, raft_lead);
        int64_t age_s = (now_ns() - proc_ns) / 1000000000LL;
        if (age_s < 0)
            age_s = 0;
        pthread_mutex_lock(&soak_res_mu);
        if (soak_csv_fp) {
            fprintf(soak_csv_fp, "%" PRId64 ",%d,%d,%" PRId64 ",%" PRIu64 ",%u,%u,%u\n",
                    ts_s, i, inc, age_s, rss_kb, fds, threads, roles);
            fflush(soak_csv_fp);
        }
        if (soak_csv_opt_fp) {
            fprintf(soak_csv_opt_fp, "%" PRId64 ",%d,%d,%" PRId64 ",%" PRIu64 ",%u,%u,%u\n",
                    ts_s, i, inc, age_s, rss_kb, fds, threads, roles);
            fflush(soak_csv_opt_fp);
        }
        pthread_mutex_unlock(&soak_res_mu);
    }

    /* 2. Scrape /metrics for per-volume disk usage, chunk-store bytes, diverged, settle backlog, and scrub age */
    uint64_t vol_bytes[SOAK_MAX_VOLS] = {0}, vol_parts[SOAK_MAX_VOLS] = {0};
    uint64_t skeys = 0, soldest = 0, yscrub = 0, cscrub = 0, total_chunk_bytes = 0;
    for (int i = 0; i < nn; i++) {
        if (nodes[i].dead_for_good)
            continue;
        pid_t pid;
        int mport, paused;
        pthread_mutex_lock(&tbl_mu);
        pid = nodes[i].pid;
        mport = nodes[i].mport;
        paused = nodes[i].paused;
        pthread_mutex_unlock(&tbl_mu);
        if (pid <= 0 || paused || mport <= 0)
            continue;
        struct soak_node_metrics m;
        soak_scrape_node(pid, mport, &m);
        if (!m.ok)
            continue;
        soak_metrics_scrapes_ok++;
        if (m.div && !ec_damaged && !soak_bounds_bad) {
            soak_bounds_bad = 1;
            snprintf(soak_bounds_msg, sizeof soak_bounds_msg,
                     "node %d reported tsdb_volume_diverged=1 on /metrics", i);
        }
        total_chunk_bytes += m.chunk_bytes;
        for (int vi = 0; vi < soak_nvols; vi++) {
            if (m.vol_disk_bytes[vi] > vol_bytes[vi])
                vol_bytes[vi] = m.vol_disk_bytes[vi];
            if (m.vol_partitions[vi] > vol_parts[vi])
                vol_parts[vi] = m.vol_partitions[vi];
        }
        if (m.max_settle_keys > skeys)
            skeys = m.max_settle_keys;
        if (m.max_settle_oldest_s > soldest)
            soldest = m.max_settle_oldest_s;
        if (m.max_young_scrub_s > yscrub)
            yscrub = m.max_young_scrub_s;
        if (m.max_chunk_scrub_s > cscrub)
            cscrub = m.max_chunk_scrub_s;
    }
    if (skeys > soak_max_settle_keys)
        soak_max_settle_keys = skeys;
    if (soldest > soak_max_settle_oldest_s)
        soak_max_settle_oldest_s = soldest;
    if (yscrub > soak_max_young_scrub_s)
        soak_max_young_scrub_s = yscrub;
    if (cscrub > soak_max_chunk_scrub_s)
        soak_max_chunk_scrub_s = cscrub;

    uint64_t settle_bound_s = seconds <= 300 ? 120ULL : 3600ULL;
    uint64_t scrub_bound_s = seconds <= 300 ? 120ULL : 2ULL * 86400ULL;
    if (soldest > settle_bound_s && !soak_bounds_bad) {
        soak_bounds_bad = 1;
        snprintf(soak_bounds_msg, sizeof soak_bounds_msg,
                 "settle backlog oldest wait %" PRIu64 " s exceeded bound %" PRIu64 " s", soldest, settle_bound_s);
    }
    if (yscrub > scrub_bound_s && !soak_bounds_bad) {
        soak_bounds_bad = 1;
        snprintf(soak_bounds_msg, sizeof soak_bounds_msg,
                 "young scrub age %" PRIu64 " s exceeded bound %" PRIu64 " s", yscrub, scrub_bound_s);
    }
    if (cscrub > scrub_bound_s && !soak_bounds_bad) {
        soak_bounds_bad = 1;
        snprintf(soak_bounds_msg, sizeof soak_bounds_msg,
                 "chunk scrub age %" PRIu64 " s exceeded bound %" PRIu64 " s", cscrub, scrub_bound_s);
    }

    int64_t disk_warmup_s = soak_disk_warmup_s();
    if (total_chunk_bytes > soak_max_chunk_bytes)
        soak_max_chunk_bytes = total_chunk_bytes;
    if (ts_s >= disk_warmup_s && total_chunk_bytes > 0) {
        if (soak_chunk_post_samples == 0)
            soak_base_chunk_bytes = total_chunk_bytes;
        soak_chunk_post_samples++;
        uint64_t cfloor = soak_base_chunk_bytes > 65536ULL ? soak_base_chunk_bytes : 65536ULL;
        if (soak_chunk_post_samples >= 2 && (double)total_chunk_bytes > (double)cfloor * 3.0 && !soak_bounds_bad) {
            soak_bounds_bad = 1;
            snprintf(soak_bounds_msg, sizeof soak_bounds_msg,
                     "EC chunk-store bytes grew unboundedly (%" PRIu64 " > 3x warmup %" PRIu64 "): retention/GC leak",
                     total_chunk_bytes, soak_base_chunk_bytes);
        }
    }
    for (int vi = 0; vi < soak_nvols; vi++) {
        struct soak_vol *sv = &soak_vols[vi];
        sv->last_disk_bytes = vol_bytes[vi];
        sv->last_partitions = vol_parts[vi];
        if (vol_bytes[vi] > sv->max_disk_bytes)
            sv->max_disk_bytes = vol_bytes[vi];
        if (vol_parts[vi] > sv->max_partitions)
            sv->max_partitions = vol_parts[vi];
        if (ts_s >= disk_warmup_s && vol_bytes[vi] > 0) {
            if (sv->post_warmup_samples == 0) {
                sv->base_disk_bytes = vol_bytes[vi];
                sv->base_partitions = vol_parts[vi];
            }
            sv->post_warmup_samples++;
            uint64_t floor_b = sv->base_disk_bytes > 32768 ? sv->base_disk_bytes : 32768;
            if (sv->post_warmup_samples >= 2 && vol_parts[vi] >= sv->base_partitions &&
                (double)vol_bytes[vi] > (double)floor_b * 2.2) {
                sv->disk_growth_consec++;
                if (sv->disk_growth_consec >= 3 && !sv->disk_growth_bad) {
                    sv->disk_growth_bad = 1;
                    snprintf(sv->disk_growth_msg, sizeof sv->disk_growth_msg,
                             "disk growth check failed on volume %s: disk_bytes=%" PRIu64 " (warmup %" PRIu64
                             "), partitions=%" PRIu64 " (warmup %" PRIu64 ") - retention not bounding disk",
                             sv->name, vol_bytes[vi], sv->base_disk_bytes, vol_parts[vi], sv->base_partitions);
                }
            } else {
                sv->disk_growth_consec = 0;
                sv->disk_growth_bad = 0;
            }
        }
    }
}

/*
 * Eligible faults from release_set[]'s built entries that match run_soak()'s setup:
 *   Always (and mini-soak < 120s): kill, partition, pause, kill2, churn, partial (EC), power (if --crashfs), slow (if --outagefs).
 *   Long soak (>= 120s): also longdown, rebuild (uses node_vol_dir), two, hold.
 *   Filtered out (incompatible preconditions with soak layout/workers):
 *     - m1: intentionally destroys kvr (m+1 down) and checks node destroyed at end.
 *     - midcommit: cps[] crash points have per-op windows and set cp_unfired on miss.
 *     - rotyoung, slowloss: hardcode nodes[i].dir/v<N> rather than --disk paths (slowloss also sets r9_loss_expected).
 *     - fwdstall, full: inspect kv_writer counters (via_entry, kv_why_full, kv_ok) rather than soak_ingest_worker.
 *     - out: r9_add_new_node() uses legacy --dir layout rather than soak mixed-disk/--role layout.
 *     - back: relies on TSDB_SFILL_TEST pause files (N_BACK) and >=3 settled .ec parts on kvr.
 *     - stripeset: nem_stripeset can pick a --role compute node as a stripe target.
 *     - rot, rotparity, rotcold, rotthenm, diskloss, mfail: set ec_damaged=1 or rely on kvr.fill / kvr.ecwide / TSDB_REPAIR_TEST.
 *     - hddeio, nvmestuck, diskback, nvmefill: require R13 --disks state (r13_disks_on, TSDB_DISK_USAGE_FILE).
 */
static int soak_pick_fault_idx(int *out_idx, int ncap)
{
    int n = 0;
    for (int i = 0; i < NRELEASE_SET && n < ncap; i++) {
        const struct release_nem *e = &release_set[i];
        if (!e->built || e->is_convert)
            continue;
        if (!nem_dispatch_find(e->name))
            continue;
        if (soak_only_rebuild() && strcmp(e->name, "rebuild")) /* honest test run: the one fault that needs an excuse */
            continue;
        int dup = 0;
        for (int j = 0; j < n; j++)
            if (!strcmp(release_set[out_idx[j]].name, e->name))
                dup = 1;
        if (dup)
            continue;
        int ok = 0;
        if (!strcmp(e->name, "kill") || !strcmp(e->name, "partition") || !strcmp(e->name, "pause") ||
            !strcmp(e->name, "kill2") || !strcmp(e->name, "churn")) {
            ok = 1;
        } else if (!strcmp(e->name, "partial")) {
            ok = want_ec_k > 0 && ec_settles;
        } else if (!strcmp(e->name, "power")) {
            ok = crashfs_so != NULL;
        } else if (!strcmp(e->name, "slow")) {
            ok = outagefs_so != NULL;
        } else if (!strcmp(e->name, "clockjump")) {
            ok = clockjump_so != NULL;
        } else if (!strcmp(e->name, "rebuild") && soak_only_rebuild()) {
            ok = 1; /* the test runs of tests/test_soak_harness.sh section 15: 100 s, under the settle backlog bound of 120 s */
        } else if (seconds >= 120 &&
                   (!strcmp(e->name, "longdown") || !strcmp(e->name, "rebuild") || !strcmp(e->name, "two") ||
                    !strcmp(e->name, "hold"))) {
            ok = 1;
        }
        if (ok)
            out_idx[n++] = i;
    }
    return n;
}

static void soak_log_state(int64_t elapsed_s)
{
    char tsbuf[32];
    soak_fmt_wall(tsbuf, sizeof tsbuf);
    uint64_t total_rows = 0, total_bytes = 0, total_del = 0, total_rep = 0, total_bulk = 0;
    for (int vi = 0; vi < soak_nvols; vi++) {
        total_rows += atomic_load(&soak_vols[vi].ingested_rows);
        total_bytes += atomic_load(&soak_vols[vi].ingested_bytes);
        total_del += atomic_load(&soak_vols[vi].deletes_ok);
        total_rep += atomic_load(&soak_vols[vi].replaces_ok);
        total_bulk += atomic_load(&soak_vols[vi].bulk_ok);
    }
    printf("[%s] soak status: t=%" PRId64 "/%d s, nodes=%d, vols=%d, faults=%u, rows=%" PRIu64 " (%.1f MiB), "
           "deletes=%" PRIu64 ", replaces=%" PRIu64 ", bulk=%" PRIu64 ", oracle_checks=%" PRIu64 ", "
           "scrapes=%" PRIu64 ", chunk_max=%" PRIu64 " B, settle_max=(%" PRIu64 " keys, %" PRIu64 " s), "
           "scrub_max=(young %" PRIu64 " s, chunk %" PRIu64 " s)\n",
           tsbuf, elapsed_s, seconds, nn, soak_nvols, soak_faults_run, total_rows,
           (double)total_bytes / (1024.0 * 1024.0), total_del, total_rep, total_bulk,
           (uint64_t)atomic_load(&soak_oracle_checks), soak_metrics_scrapes_ok, soak_max_chunk_bytes,
           soak_max_settle_keys, soak_max_settle_oldest_s, soak_max_young_scrub_s, soak_max_chunk_scrub_s);
    for (int vi = 0; vi < soak_nvols; vi++) {
        struct soak_vol *sv = &soak_vols[vi];
        printf("  vol %s: disk=%" PRIu64 " B (base %" PRIu64 " B), parts=%" PRIu64 " (base %" PRIu64 "), ingested=%" PRIu64 " rows\n",
               sv->name, sv->last_disk_bytes, sv->base_disk_bytes, sv->last_partitions, sv->base_partitions,
               (uint64_t)atomic_load(&sv->ingested_rows));
    }
    fflush(stdout);
}

static void soak_write_targets_json(void)
{
    if (!soak_targets_path[0])
        return;
    int mports[MAXN];
    int dead[MAXN];
    int n = nn;
    pthread_mutex_lock(&tbl_mu);
    for (int i = 0; i < n && i < MAXN; i++) {
        mports[i] = nodes[i].mport;
        dead[i] = nodes[i].dead_for_good;
    }
    pthread_mutex_unlock(&tbl_mu);

    char tmp[PATH_MAX + 16];
    snprintf(tmp, sizeof tmp, "%s.tmp", soak_targets_path);
    FILE *f = fopen(tmp, "w");
    if (!f)
        return;
    fprintf(f, "[{\"targets\": [");
    int first = 1;
    for (int i = 0; i < n && i < MAXN; i++) {
        if (!dead[i] && mports[i] > 0) {
            fprintf(f, "%s\"127.0.0.1:%d\"", first ? "" : ", ", mports[i]);
            first = 0;
        }
    }
    fprintf(f, "], \"labels\": {\"job\": \"tsdb\"}}]\n");
    fflush(f);
    fclose(f);
    (void)rename(tmp, soak_targets_path);
}

static void soak_json_escape(const char *src, char *dst, size_t cap)
{
    size_t o = 0;
    for (const char *p = src ? src : ""; *p && o + 3 < cap; p++) {
        if (*p == '"' || *p == '\\') {
            dst[o++] = '\\';
            dst[o++] = *p;
        } else if ((unsigned char)*p < 0x20) {
            dst[o++] = ' ';
        } else {
            dst[o++] = *p;
        }
    }
    dst[o] = '\0';
}

static void soak_emit_event(const char *category, const char *kind, const char *phase, const char *detail)
{
    if (!soak_events_fp)
        return;
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    double t = (double)ts.tv_sec + (double)ts.tv_nsec / 1e9;
    char esc[512];
    soak_json_escape(detail, esc, sizeof esc);
    pthread_mutex_lock(&soak_events_mu);
    if (soak_events_fp) {
        fprintf(soak_events_fp, "{\"ts\":%.3f,\"category\":\"%s\",\"kind\":\"%s\",\"phase\":\"%s\",\"detail\":\"%s\"}\n",
                t, category ? category : "", kind ? kind : "", phase ? phase : "", esc);
        fflush(soak_events_fp);
    }
    pthread_mutex_unlock(&soak_events_mu);
}

static void soak_record_op(const char *kind, int64_t start_s, int64_t dur_s, int ok, const char *detail)
{
    if (soak_ops_n == soak_ops_cap) {
        size_t ncap = soak_ops_cap ? soak_ops_cap * 2 : 64;
        struct soak_op_rec *np = realloc(soak_ops_hist, ncap * sizeof *np);
        if (!np)
            die(2, "out of memory");
        soak_ops_hist = np;
        soak_ops_cap = ncap;
    }
    struct soak_op_rec *r = &soak_ops_hist[soak_ops_n++];
    memset(r, 0, sizeof *r);
    snprintf(r->kind, sizeof r->kind, "%s", kind);
    r->start_s = start_s;
    r->dur_s = dur_s;
    r->ok = ok ? 1 : 0;
    snprintf(r->detail, sizeof r->detail, "%s", detail ? detail : "");
    if (!ok)
        soak_ops_fail++;
    if (soak_ops_fp) {
        fprintf(soak_ops_fp, "kind=%s start_s=%" PRId64 " duration_s=%" PRId64 " status=%s detail=%s\n",
                r->kind, r->start_s, r->dur_s, r->ok ? "PASS" : "FAIL", r->detail);
        fflush(soak_ops_fp);
    }
}

static void soak_maybe_sample(void)
{
    int64_t now = now_ms();
    if (soak_sample_next_ms > 0 && now >= soak_sample_next_ms) {
        soak_sample_once();
        for (int vi = 0; vi < soak_nvols; vi++)
            soak_verify_vol(vi, 0);
        soak_sample_next_ms = now_ms() + (int64_t)soak_sample_s * 1000LL;
    }
}

static int soak_run_cli(const char *const argv[], char *out, size_t out_cap, int timeout_s)
{
    const char *cli = getenv("TSDB_CLI") ? getenv("TSDB_CLI") : "./build/tsdb";
    if (out && out_cap > 0)
        out[0] = '\0';
    int pfd[2];
    if (pipe(pfd) != 0)
        return -1;
    pid_t pid = fork();
    if (pid < 0) {
        close(pfd[0]);
        close(pfd[1]);
        return -1;
    }
    if (pid == 0) {
        close(pfd[0]);
        dup2(pfd[1], STDOUT_FILENO);
        dup2(pfd[1], STDERR_FILENO);
        close(pfd[1]);
        execvp(cli, (char *const *)argv);
        _exit(127);
    }
    close(pfd[1]);
    int fl = fcntl(pfd[0], F_GETFL, 0);
    if (fl >= 0)
        fcntl(pfd[0], F_SETFL, fl | O_NONBLOCK);
    size_t len = 0;
    int64_t deadline = now_ms() + (int64_t)timeout_s * 1000LL;
    int exited = 0, wst = 0;
    for (;;) {
        char buf[1024];
        for (;;) {
            ssize_t r = read(pfd[0], buf, sizeof buf);
            if (r > 0) {
                if (out && len + 1 < out_cap) {
                    size_t cp = (size_t)r;
                    if (len + cp >= out_cap)
                        cp = out_cap - 1 - len;
                    memcpy(out + len, buf, cp);
                    len += cp;
                    out[len] = '\0';
                }
            } else {
                break;
            }
        }
        pid_t wp = waitpid(pid, &wst, WNOHANG);
        if (wp == pid) {
            exited = 1;
            break;
        }
        if (now_ms() >= deadline) {
            signal_child(pid, SIGTERM);
            usleep(200000);
            if (waitpid(pid, &wst, WNOHANG) != pid) {
                signal_child(pid, SIGKILL);
                waitpid(pid, &wst, 0);
            }
            close(pfd[0]);
            return -1;
        }
        soak_maybe_sample();
        usleep(50000);
    }
    for (;;) {
        char buf[1024];
        ssize_t r = read(pfd[0], buf, sizeof buf);
        if (r <= 0)
            break;
        if (out && len + 1 < out_cap) {
            size_t cp = (size_t)r;
            if (len + cp >= out_cap)
                cp = out_cap - 1 - len;
            memcpy(out + len, buf, cp);
            len += cp;
            out[len] = '\0';
        }
    }
    close(pfd[0]);
    if (!exited)
        return -1;
    return WIFEXITED(wst) ? WEXITSTATUS(wst) : -1;
}

static int soak_alive_peer(int avoid_idx, char *out, size_t cap)
{
    int rl = r9_find_raft_leader();
    if (rl >= 0 && rl != avoid_idx && !nodes[rl].dead_for_good) {
        pid_t pid = 0;
        int pp = 0;
        node_snap(rl, &pid, NULL, &pp);
        if (pid > 0 && pp > 0) {
            snprintf(out, cap, "127.0.0.1:%d", pp);
            return rl;
        }
    }
    for (int i = 0; i < nn; i++) {
        if (i == avoid_idx || nodes[i].dead_for_good)
            continue;
        pid_t pid = 0;
        int pp = 0;
        node_snap(i, &pid, NULL, &pp);
        if (pid > 0 && pp > 0) {
            snprintf(out, cap, "127.0.0.1:%d", pp);
            return i;
        }
    }
    return -1;
}

static int soak_wait_all_vols_healthy(int timeout_ms)
{
    for (int64_t t0 = now_ms(); now_ms() - t0 < timeout_ms; usleep(200000)) {
        check_unexpected_exits();
        soak_maybe_sample();
        int rl = r9_find_raft_leader();
        if (rl < 0)
            rl = 0;
        struct view v;
        if (view_get(rl, &v, 2000) != 0)
            continue;
        int ok = v.m.initialised && v.m.nvolumes > 0;
        for (uint32_t i = 0; i < v.m.nvolumes && ok; i++) {
            const struct meta_volume *mv = &v.m.volumes[i];
            if (mv->kind != META_VOL_REPLICATED || mv->leader == 0 || mv->nisr < mv->nrep) {
                ok = 0;
                break;
            }
            for (uint32_t r = 0; r < mv->nrep; r++) {
                if (mv->rep[r].learner || mv->rep[r].replaces) {
                    ok = 0;
                    break;
                }
                const struct meta_member *mb = meta_member(&v.m, mv->rep[r].node);
                if (!mb || mb->state != META_UP) {
                    ok = 0;
                    break;
                }
            }
            for (uint32_t p = 0; p < mv->nstripe && ok; p++) {
                if (mv->stripe_pos[p].state != META_STRIPE_WHOLE)
                    ok = 0;
            }
        }
        view_free(&v);
        if (ok)
            return 0;
    }
    return -1;
}

static int soak_upgrade_status(int avoid_idx, struct cluster_upgrade_status *st)
{
    memset(st, 0, sizeof *st);
    char addr[64], err[256] = "";
    if (soak_alive_peer(avoid_idx, addr, sizeof addr) < 0)
        return -1;
    int rc = 0;
    uint8_t *rep = NULL;
    size_t len = 0;
    if (cluster_admin(addr, secret, secret_len, CLUSTER_OP_UPGRADE_STATUS, NULL, 0, 5000, &rc, &rep, &len, err,
                      sizeof err) != 0)
        return -1;
    if (rc == CLUSTER_ERR_NOTLEADER && len > 0 && len < sizeof addr) {
        memcpy(addr, rep, len);
        addr[len] = '\0';
        free(rep);
        rep = NULL;
        len = 0;
        if (cluster_admin(addr, secret, secret_len, CLUSTER_OP_UPGRADE_STATUS, NULL, 0, 5000, &rc, &rep, &len, err,
                          sizeof err) != 0)
            return -1;
    }
    int drc = (rc == 0) ? cupgrade_status_decode(rep, len, st) : -1;
    free(rep);
    return drc;
}

/* How long the sustained member kill lasts: past rebuild_after_s from 10 minutes on (design §10.5: the soak must see a
 * member go OUT, its chunks rebuilt elsewhere and the member come back), a few seconds in the short soaks. */
static int64_t soak_nodedown_hold_ms(void)
{
    return seconds >= 600 ? ((int64_t)S.rebuild_after_s + 90) * 1000LL : 9000;
}

static void soak_nem_nodedown(void)
{
    int rl = r9_find_raft_leader();
    int cand_nonlead[MAXN], n_nonlead = 0;
    int cand[MAXN], nc = 0;
    for (int i = 0; i < nn; i++) {
        if (i == rl || nodes[i].dead_for_good)
            continue;
        pid_t pid = 0;
        node_snap(i, &pid, NULL, NULL);
        if (pid > 0) {
            cand[nc++] = i;
            int is_vlead = 0;
            for (int vi = 0; vi < soak_nvols && vi < SOAK_MAX_VOLS; vi++)
                if (atomic_load(&soak_vols[vi].leader) == i)
                    is_vlead = 1;
            if (!is_vlead)
                cand_nonlead[n_nonlead++] = i;
        }
    }
    if (nc == 0)
        return;
    int target = n_nonlead > 0 ? cand_nonlead[rnd() % (uint64_t)n_nonlead] : cand[rnd() % (uint64_t)nc];
    int st = stop_node(target, SIGKILL);
    if (!(WIFSIGNALED(st) && WTERMSIG(st) == SIGKILL))
        return;
    effect_seen = 1;
    int hold_ms_dur = (int)soak_nodedown_hold_ms();
    for (int64_t t0 = now_ms(); now_ms() - t0 < hold_ms_dur; usleep(200000)) {
        check_unexpected_exits();
        soak_maybe_sample();
    }
    uint32_t tid = atomic_load(&nodes[target].id);
    if (seconds >= 600) {
        /* design 10.5: the soak sees a member go OUT. The hold lasts past rebuild_after_s, the member must be OUT by now
         * (a minute more for the leader's tick and the mass-OUT guard); one that never goes OUT means the timer, the guard
         * or the rebuild is broken, or the run did not see what it claims to. */
        uint8_t mst = META_UP;
        int64_t t0 = now_ms();
        while (now_ms() - t0 < 60000 && !(r9_member_state(tid, &mst, NULL) == 0 && mst == META_OUT)) {
            check_unexpected_exits();
            soak_maybe_sample();
            usleep(500000);
        }
        if (mst != META_OUT)
            die(1, "soak: member %" PRIu32 " (node %d) was down for %d s and is not OUT (state %s): rebuild_after_s %u", tid,
                target, hold_ms_dur / 1000 + 60, meta_member_state_name(mst), (unsigned)S.rebuild_after_s);
    }
    restart_node(target);
    settle("nodedown");
    (void)soak_wait_all_vols_healthy(30000);
    (void)rep_sync_members();
    if (seconds >= 600) { /* and it comes back: OUT -> UP is on a higher incarnation, which the restart brings */
        uint8_t mst = META_OUT;
        int64_t t0 = now_ms();
        while (now_ms() - t0 < 120000 && !(r9_member_state(tid, &mst, NULL) == 0 && mst == META_UP)) {
            check_unexpected_exits();
            soak_maybe_sample();
            usleep(500000);
        }
        if (mst != META_UP)
            die(1, "soak: member %" PRIu32 " (node %d), restarted after it went OUT, is not UP again in 120 s (state %s)", tid,
                target, meta_member_state_name(mst));
    }
}

static void soak_op_prepare(int64_t t_start)
{
    int64_t op_t0 = now_ms();
    int64_t start_s = (op_t0 - t_start) / 1000;
    const char *tsdbd_bin = getenv("TSDBD") ? getenv("TSDBD") : "./build/tsdbd";
    char detail[256] = "";
    int ok = 1, restarted = 0, total = 0;

    printf("[soak-op] starting rolling node prepare across %d servers...\n", nn);
    fflush(stdout);
    soak_emit_event("op", "prepare", "start", "rolling node prepare");

    (void)soak_wait_all_vols_healthy(30000);

    for (int i = 0; i < nn && ok; i++) {
        if (nodes[i].dead_for_good)
            continue;
        total++;
        uint32_t nid = atomic_load(&nodes[i].id);
        char nid_str[24], peer[64], out[1024] = "";
        snprintf(nid_str, sizeof nid_str, "%" PRIu32, nid);

        int prep_ok = 0;
        for (int attempt = 0; attempt < 15 && !prep_ok; attempt++) {
            if (soak_alive_peer(i, peer, sizeof peer) < 0)
                break;
            const char *argv[] = {"tsdb", "cluster", "node", "prepare", peer, nid_str,
                                  "--to", tsdbd_bin, "--for", "30m", "--secret-file", secret_path, NULL};
            int crc = soak_run_cli(argv, out, sizeof out, 30);
            if (crc == 0) {
                prep_ok = 1;
                break;
            }
            soak_maybe_sample();
            usleep(500000);
        }
        if (!prep_ok) {
            snprintf(detail, sizeof detail, "node %d (id %" PRIu32 ") prepare failed: %.120s", i, nid, out);
            ok = 0;
            break;
        }

        int ready = 0;
        for (int64_t w0 = now_ms(); now_ms() - w0 < 60000; usleep(150000)) {
            check_unexpected_exits();
            soak_maybe_sample();
            struct cluster_upgrade_status st;
            if (soak_upgrade_status(i, &st) == 0) {
                ready = (st.prepared_node == nid && st.prepared_ready == 1);
                cupgrade_status_free(&st);
                if (ready)
                    break;
            }
        }
        if (!ready) {
            if (soak_alive_peer(i, peer, sizeof peer) >= 0) {
                const char *cargv[] = {"tsdb", "cluster", "node", "prepare", peer, nid_str,
                                       "--cancel", "--secret-file", secret_path, NULL};
                (void)soak_run_cli(cargv, out, sizeof out, 15);
            }
            snprintf(detail, sizeof detail, "node %d (id %" PRIu32 ") did not reach READY within 60 s", i, nid);
            ok = 0;
            break;
        }

        int wst = stop_node(i, SIGTERM);
        if (!(WIFEXITED(wst) && WEXITSTATUS(wst) == 0)) {
            restart_node(i);
            if (soak_alive_peer(i, peer, sizeof peer) >= 0) {
                const char *cargv[] = {"tsdb", "cluster", "node", "prepare", peer, nid_str,
                                       "--cancel", "--secret-file", secret_path, NULL};
                (void)soak_run_cli(cargv, out, sizeof out, 15);
            }
            snprintf(detail, sizeof detail, "node %d unclean SIGTERM stop (0x%x)", i, wst);
            ok = 0;
            break;
        }
        restart_node(i);

        int rejoined = 0;
        for (int64_t w0 = now_ms(); now_ms() - w0 < 60000; usleep(200000)) {
            check_unexpected_exits();
            soak_maybe_sample();
            struct cluster_upgrade_status st;
            if (soak_upgrade_status(-1, &st) != 0)
                continue;
            uint32_t pn = st.prepared_node;
            cupgrade_status_free(&st);
            if (pn != 0)
                continue;
            int rl = r9_find_raft_leader();
            struct view v;
            if (view_get(rl >= 0 ? rl : 0, &v, 2000) != 0)
                continue;
            const struct meta_member *mb = meta_member(&v.m, nid);
            int all_isr = (mb && mb->state == META_UP);
            for (uint32_t vi = 0; vi < v.m.nvolumes && all_isr; vi++) {
                const struct meta_volume *mv = &v.m.volumes[vi];
                const struct meta_replica *mr = meta_replica(mv, nid);
                if (mr && (mr->learner || !meta_volume_in_isr(mv, nid)))
                    all_isr = 0;
                for (uint32_t p = 0; p < mv->nstripe && all_isr; p++) {
                    if (mv->stripe[p] == nid && mv->stripe_pos[p].state != META_STRIPE_WHOLE)
                        all_isr = 0;
                }
            }
            view_free(&v);
            if (all_isr) {
                rejoined = 1;
                break;
            }
        }
        if (!rejoined) {
            snprintf(detail, sizeof detail, "node %d (id %" PRIu32 ") did not rejoin all ISRs / clear prepared_node", i, nid);
            ok = 0;
            break;
        }
        restarted++;
    }

    if (ok)
        snprintf(detail, sizeof detail, "nodes=%d/%d", restarted, total);
    int64_t dur_s = (now_ms() - op_t0) / 1000;
    soak_emit_event("op", "prepare", "end", detail);
    soak_record_op("prepare", start_s, dur_s, ok, detail);
    printf("[soak-op] prepare %s (%" PRId64 " s, %s)\n", ok ? "PASS" : "FAIL", dur_s, detail);
    fflush(stdout);
}

static void soak_op_backup(int64_t t_start)
{
    int64_t op_t0 = now_ms();
    int64_t start_s = (op_t0 - t_start) / 1000;
    char detail[256] = "", peer[64], out[4096];
    int ok = 1;

    printf("[soak-op] starting cluster backup -> %s...\n", soak_bk_dir);
    fflush(stdout);
    soak_emit_event("op", "backup", "start", soak_bk_dir);

    struct soak_bk_vol cand[SOAK_MAX_VOLS];
    int ncand = soak_nvols < SOAK_MAX_VOLS ? soak_nvols : SOAK_MAX_VOLS;
    memset(cand, 0, sizeof cand);
    for (int vi = 0; vi < ncand; vi++) {
        struct soak_vol *sv = &soak_vols[vi];
        snprintf(cand[vi].name, sizeof cand[vi].name, "%.63s", sv->name);
        cand[vi].number = sv->number;
        cand[vi].redundancy = sv->ec_k ? META_RED_EC : META_RED_REPLICAS;
        cand[vi].ec_k = sv->ec_k;
        cand[vi].ec_m = sv->ec_m;
        cand[vi].nrep = sv->replicas;
        pthread_mutex_lock(&sv->omu);
        memcpy(cand[vi].floor_acked, sv->o_acked, sizeof cand[vi].floor_acked);
        pthread_mutex_unlock(&sv->omu);
    }

    uint64_t bk_id = 0;
    if (soak_alive_peer(-1, peer, sizeof peer) < 0) {
        snprintf(detail, sizeof detail, "no alive peer");
        ok = 0;
    } else {
        const char *argv[] = {"tsdb", "cluster", "backup", peer, "--to", soak_bk_dir, "--secret-file", secret_path, NULL};
        int crc = soak_run_cli(argv, out, sizeof out, 300);
        if (crc != 0) {
            snprintf(detail, sizeof detail, "backup command failed (rc=%d): %.120s", crc, out);
            ok = 0;
        } else {
            const char *p = strstr(out, "backup ");
            while (p) {
                unsigned long long id_val = 0;
                int nch = 0;
                if (sscanf(p, "backup %llu complete%n", &id_val, &nch) == 1 && nch > 0 && id_val > 0) {
                    bk_id = (uint64_t)id_val;
                    break;
                }
                p = strstr(p + 7, "backup ");
            }
            if (bk_id == 0) {
                snprintf(detail, sizeof detail, "could not parse backup id from output: %.120s", out);
                ok = 0;
            }
        }
    }

    for (int vi = 0; vi < ncand; vi++) {
        struct soak_vol *sv = &soak_vols[vi];
        pthread_mutex_lock(&sv->omu);
        for (int k = 0; k < SOAK_ORACLE_KEYS; k++) {
            uint32_t c = sv->o_inflight[k] > sv->o_acked[k] ? sv->o_inflight[k] : sv->o_acked[k];
            cand[vi].ceil_inflight[k] = c;
        }
        pthread_mutex_unlock(&sv->omu);
    }

    if (ok) {
        int got_geom = 0;
        for (int attempt = 0; attempt < 5 && !got_geom; attempt++) {
            int rl = r9_find_raft_leader();
            struct view v;
            if (view_get(rl >= 0 ? rl : 0, &v, 5000) == 0) {
                int matched = 0;
                for (int vi = 0; vi < ncand; vi++) {
                    const struct meta_volume *mv = meta_volume(&v.m, cand[vi].number);
                    if (mv) {
                        cand[vi].redundancy = mv->redundancy;
                        cand[vi].ec_k = mv->ec_k;
                        cand[vi].ec_m = mv->ec_m;
                        cand[vi].nrep = mv->nrep;
                        matched++;
                    }
                }
                view_free(&v);
                if (matched == ncand)
                    got_geom = 1;
            }
            if (!got_geom)
                usleep(200000);
        }
        if (!got_geom) {
            snprintf(detail, sizeof detail, "backup metadata view_get failed for %d volume(s)", ncand);
            ok = 0;
        }
    }
    if (ok) {
        char id_str[32];
        snprintf(id_str, sizeof id_str, "%" PRIu64, bk_id);
        const char *vargv[] = {"tsdb", "cluster", "backup", "verify", soak_bk_dir, id_str, NULL};
        int vrc = soak_run_cli(vargv, out, sizeof out, 300);
        if (vrc != 0) {
            snprintf(detail, sizeof detail, "backup verify %" PRIu64 " failed (rc=%d): %.120s", bk_id, vrc, out);
            ok = 0;
        }
    }

    if (ok) {
        soak_bk_id = bk_id;
        soak_bk_nvols = ncand;
        memcpy(soak_bk_vols, cand, sizeof cand);
        soak_have_bk = 1;
        snprintf(detail, sizeof detail, "id=%" PRIu64 ",vols=%d", bk_id, ncand);
    }
    int64_t dur_s = (now_ms() - op_t0) / 1000;
    soak_emit_event("op", "backup", "end", detail);
    soak_record_op("backup", start_s, dur_s, ok, detail);
    printf("[soak-op] backup %s (%" PRId64 " s, %s)\n", ok ? "PASS" : "FAIL", dur_s, detail);
    fflush(stdout);
}

static void soak_stop_restore_cluster(pid_t r_pids[MAXN], int r_nn)
{
    for (int i = 0; i < r_nn; i++) {
        if (r_pids[i] > 1)
            signal_child(r_pids[i], SIGTERM);
    }
    int64_t t0 = now_ms();
    int left = 0;
    for (int i = 0; i < r_nn; i++)
        if (r_pids[i] > 1)
            left++;
    while (left > 0 && now_ms() - t0 < 8000) {
        for (int i = 0; i < r_nn; i++) {
            if (r_pids[i] <= 1)
                continue;
            int st = 0;
            if (waitpid(r_pids[i], &st, WNOHANG) == r_pids[i]) {
                r_pids[i] = 0;
                left--;
            }
        }
        if (left > 0)
            usleep(50000);
    }
    for (int i = 0; i < r_nn; i++) {
        if (r_pids[i] > 1) {
            signal_child(r_pids[i], SIGKILL);
            waitpid(r_pids[i], NULL, 0);
            r_pids[i] = 0;
        }
    }
}

static void soak_op_restore(int64_t t_start)
{
    if (!soak_have_bk)
        return;
    int64_t op_t0 = now_ms();
    int64_t start_s = (op_t0 - t_start) / 1000;
    char detail[256] = "", out[4096];
    int ok = 1;

    int r_nn = 3, need_hdd = 0;
    for (int vi = 0; vi < soak_bk_nvols; vi++) {
        int need = soak_bk_vols[vi].redundancy == META_RED_EC
                       ? (int)soak_bk_vols[vi].ec_k + (int)soak_bk_vols[vi].ec_m
                       : (int)soak_bk_vols[vi].nrep;
        if (soak_bk_vols[vi].redundancy == META_RED_EC)
            need_hdd = 1;
        if (need > r_nn)
            r_nn = need;
    }
    if (r_nn > MAXN)
        r_nn = MAXN;

    char rdir[PATH_MAX];
    snprintf(rdir, sizeof rdir, "%s/restore.XXXXXX", rundir);
    if (!mkdtemp(rdir)) {
        snprintf(detail, sizeof detail, "mkdtemp restore failed: %s", strerror(errno));
        soak_record_op("restore-compare", start_s, 0, 0, detail);
        return;
    }

    printf("[soak-op] starting restore-compare of backup %" PRIu64 " into fresh %d-node cluster (%s)...\n",
           soak_bk_id, r_nn, rdir);
    fflush(stdout);
    soak_emit_event("op", "restore-compare", "start", rdir);

    char rsec[PATH_MAX + 32], rerr[256];
    snprintf(rsec, sizeof rsec, "%s/secret", rdir);
    pid_t r_pids[MAXN] = {0};
    int r_cports[MAXN] = {0}, r_pports[MAXN] = {0};

    if (cluster_make_secret(rsec, rerr, sizeof rerr) != 0) {
        snprintf(detail, sizeof detail, "restore secret: %.200s", rerr);
        ok = 0;
    }

    const char *tsdbd_bin = getenv("TSDBD") ? getenv("TSDBD") : "./build/tsdbd";
    char follow_flag[64];
    th_follow_me(follow_flag, sizeof follow_flag);

    for (int i = 0; i < r_nn && ok; i++) {
        char nd[PATH_MAX + 32], st[PATH_MAX + 48], ssd[PATH_MAX + 48], hdd[PATH_MAX + 48];
        char pf[PATH_MAX + 48], logf[PATH_MAX + 48], rack[32];
        snprintf(nd, sizeof nd, "%s/n%d", rdir, i);
        snprintf(st, sizeof st, "%s/state", nd);
        snprintf(ssd, sizeof ssd, "%s/ssd", nd);
        snprintf(hdd, sizeof hdd, "%s/hdd", nd);
        snprintf(pf, sizeof pf, "%s/port", nd);
        snprintf(logf, sizeof logf, "%s/log", nd);
        snprintf(rack, sizeof rack, "rrack%d", i);
        mkdir(nd, 0755);
        mkdir(st, 0755);
        mkdir(ssd, 0755);
        if (need_hdd)
            mkdir(hdd, 0755);

        char ssd_spec[PATH_MAX + 56], hdd_spec[PATH_MAX + 56];
        snprintf(ssd_spec, sizeof ssd_spec, "%s:ssd", ssd);
        snprintf(hdd_spec, sizeof hdd_spec, "%s:hdd", hdd);
        const char *d1[] = {"tsdb", "disk", "init", ssd_spec, NULL};
        if (soak_run_cli(d1, out, sizeof out, 20) != 0) {
            snprintf(detail, sizeof detail, "restore disk init %.180s failed", ssd_spec);
            ok = 0;
            break;
        }
        if (need_hdd) {
            const char *d2[] = {"tsdb", "disk", "init", hdd_spec, NULL};
            if (soak_run_cli(d2, out, sizeof out, 20) != 0) {
                snprintf(detail, sizeof detail, "restore disk init %.180s failed", hdd_spec);
                ok = 0;
                break;
            }
        }

        const char *argv[48];
        int na = 0;
        argv[na++] = "tsdbd";
        argv[na++] = "--no-auth";
        argv[na++] = follow_flag;
        argv[na++] = "--io";
        argv[na++] = "epoll";
        argv[na++] = "--disk";
        argv[na++] = ssd_spec;
        if (need_hdd) {
            argv[na++] = "--disk";
            argv[na++] = hdd_spec;
        }
        argv[na++] = "--allow-shared-device";
        argv[na++] = "--state-dir";
        argv[na++] = st;
        argv[na++] = "--cluster";
        argv[na++] = "--role";
        argv[na++] = "compute,storage,coordinator";
        argv[na++] = "--cluster-secret-file";
        argv[na++] = rsec;
        argv[na++] = "--rack";
        argv[na++] = rack;
        argv[na++] = "--port";
        argv[na++] = "0";
        argv[na++] = "--peer-port";
        argv[na++] = "0";
        argv[na++] = "--port-file";
        argv[na++] = pf;
        argv[na] = NULL;

        pid_t pid = fork();
        if (pid < 0) {
            snprintf(detail, sizeof detail, "fork restore node %d: %s", i, strerror(errno));
            ok = 0;
            break;
        }
        if (pid == 0) {
            int lfd = open(logf, O_WRONLY | O_CREAT | O_APPEND, 0644);
            if (lfd >= 0) {
                dup2(lfd, STDOUT_FILENO);
                dup2(lfd, STDERR_FILENO);
                close(lfd);
            }
            execvp(tsdbd_bin, (char *const *)argv);
            _exit(127);
        }
        r_pids[i] = pid;
    }

    if (ok) {
        int ready = 0;
        int64_t t0 = now_ms();
        while (ready < r_nn && now_ms() - t0 < 45000) {
            for (int i = 0; i < r_nn; i++) {
                if (r_cports[i] > 0)
                    continue;
                char pf[PATH_MAX + 48], why[512] = "";
                snprintf(pf, sizeof pf, "%s/n%d/port", rdir, i);
                int mp = 0, pp = 0, st = 0;
                int cp = poll_portfile(pf, r_pids[i], &mp, &pp, &st, why, sizeof why);
                if (cp == TH_EXITED) {
                    r_pids[i] = 0;
                    snprintf(detail, sizeof detail, "restore node %d exited during startup: %s", i, why);
                    ok = 0;
                    break;
                }
                if (cp == TH_BAD) {
                    snprintf(detail, sizeof detail, "restore node %d bad portfile: %s", i, why);
                    ok = 0;
                    break;
                }
                if (cp > 0 && pp > 0) {
                    r_cports[i] = cp;
                    r_pports[i] = pp;
                    ready++;
                }
            }
            if (!ok)
                break;
            soak_maybe_sample();
            usleep(20000);
        }
        if (ok && ready < r_nn) {
            snprintf(detail, sizeof detail, "restore nodes did not all write port files within 45 s");
            ok = 0;
        }
    }

    char peer0[64];
    snprintf(peer0, sizeof peer0, "127.0.0.1:%d", r_pports[0]);
    if (ok) {
        const char *iargv[] = {"tsdb", "cluster", "init", peer0, "--secret-file", rsec, NULL};
        int crc = soak_run_cli(iargv, out, sizeof out, 30);
        if (crc != 0) {
            snprintf(detail, sizeof detail, "restore cluster init failed (rc=%d): %.120s", crc, out);
            ok = 0;
        }
    }
    for (int i = 1; i < r_nn && ok; i++) {
        char peeri[64];
        snprintf(peeri, sizeof peeri, "127.0.0.1:%d", r_pports[i]);
        const char *aargv[] = {"tsdb", "cluster", "node", "add", peer0, peeri, "--secret-file", rsec, NULL};
        int crc = soak_run_cli(aargv, out, sizeof out, 30);
        if (crc != 0) {
            snprintf(detail, sizeof detail, "restore node add %d failed (rc=%d): %.120s", i, crc, out);
            ok = 0;
        }
    }

    uint8_t r_sec[128];
    size_t r_slen = 0;
    if (ok && cluster_read_secret(rsec, r_sec, sizeof r_sec, &r_slen, rerr, sizeof rerr) != 0) {
        snprintf(detail, sizeof detail, "read restore secret: %.200s", rerr);
        ok = 0;
    }

    if (ok) {
        int all_up = 0;
        for (int64_t t0 = now_ms(); now_ms() - t0 < 30000; usleep(150000)) {
            soak_maybe_sample();
            int rc = 0;
            uint8_t *raw = NULL;
            size_t rlen = 0;
            if (cluster_admin(peer0, r_sec, r_slen, CLUSTER_OP_STATUS, NULL, 0, 5000, &rc, &raw, &rlen, rerr,
                              sizeof rerr) != 0 || rc != 0) {
                free(raw);
                continue;
            }
            struct cluster_status cst;
            struct meta_state ms;
            meta_init(&ms);
            if (cluster_status_parse(raw, rlen, &cst) == 0 && cst.image_len &&
                meta_snapshot_decode(&ms, cst.image, cst.image_len) == META_OK) {
                int up_cnt = 0;
                for (uint32_t m = 0; m < ms.nmembers; m++) {
                    if (ms.members[m].state == META_UP && ms.members[m].ndisks >= (uint32_t)(1 + need_hdd)) {
                        int dok = 1;
                        for (uint32_t d = 0; d < ms.members[m].ndisks; d++)
                            if (ms.members[m].disks[d].state != META_STORE_UP)
                                dok = 0;
                        if (dok)
                            up_cnt++;
                    }
                }
                if (up_cnt == r_nn)
                    all_up = 1;
            }
            meta_free(&ms);
            cluster_status_free(&cst);
            free(raw);
            if (all_up)
                break;
        }
        if (!all_up) {
            snprintf(detail, sizeof detail, "restore cluster members/disks did not become UP within 30 s");
            ok = 0;
        }
    }

    if (ok) {
        char id_str[32];
        snprintf(id_str, sizeof id_str, "%" PRIu64, soak_bk_id);
        const char *rargv[] = {"tsdb", "cluster", "restore-data", peer0, "--from", soak_bk_dir,
                               "--id", id_str, "--secret-file", rsec, NULL};
        int crc = soak_run_cli(rargv, out, sizeof out, 240);
        if (crc != 0) {
            snprintf(detail, sizeof detail, "restore-data failed (rc=%d): %.120s", crc, out);
            ok = 0;
        }
    }

    int keys_verified = 0;
    uint64_t arch_rows = 0;
    if (ok) {
        uint32_t vol_leader_id[SOAK_MAX_VOLS] = {0};
        int vols_ready = 0;
        for (int64_t t0 = now_ms(); now_ms() - t0 < 30000; usleep(150000)) {
            soak_maybe_sample();
            int rc = 0;
            uint8_t *raw = NULL;
            size_t rlen = 0;
            if (cluster_admin(peer0, r_sec, r_slen, CLUSTER_OP_STATUS, NULL, 0, 5000, &rc, &raw, &rlen, rerr,
                              sizeof rerr) != 0 || rc != 0) {
                free(raw);
                continue;
            }
            struct cluster_status cst;
            struct meta_state ms;
            meta_init(&ms);
            if (cluster_status_parse(raw, rlen, &cst) == 0 && cst.image_len &&
                meta_snapshot_decode(&ms, cst.image, cst.image_len) == META_OK) {
                int rdy = 0;
                for (int vi = 0; vi < soak_bk_nvols; vi++) {
                    for (uint32_t j = 0; j < ms.nvolumes; j++) {
                        if (!strcmp(ms.volumes[j].name, soak_bk_vols[vi].name) && ms.volumes[j].leader > 0 &&
                            ms.volumes[j].nisr >= ms.volumes[j].min_isr) {
                            vol_leader_id[vi] = ms.volumes[j].leader;
                            rdy++;
                            break;
                        }
                    }
                }
                if (rdy == soak_bk_nvols)
                    vols_ready = 1;
            }
            meta_free(&ms);
            cluster_status_free(&cst);
            free(raw);
            if (vols_ready)
                break;
        }
        if (!vols_ready) {
            snprintf(detail, sizeof detail, "restored volumes did not elect leaders within 30 s");
            ok = 0;
        }

        for (int vi = 0; vi < soak_bk_nvols && vi < SOAK_MAX_VOLS && ok; vi++) {
            int lidx = (vol_leader_id[vi] >= 1 && vol_leader_id[vi] <= (uint32_t)r_nn)
                           ? (int)(vol_leader_id[vi] - 1)
                           : 0;
            char sname[96];
            snprintf(sname, sizeof sname, "%.64s.oracle", soak_bk_vols[vi].name);
            tsdb_points pts;
            memset(&pts, 0, sizeof pts);
            int qok = 0;
            for (int attempt = 0; attempt < 25 && !qok; attempt++) {
                int try_idx = (lidx + attempt) % r_nn;
                tsdbc *c = NULL;
                if (tsdbc_connect("127.0.0.1", r_cports[try_idx], &c) != 0) {
                    usleep(100000);
                    continue;
                }
                tsdbc_set_timeout(c, 5000);
                tsdb_sid rsid = 0;
                int src = tsdbc_series_at(c, sname, soak_bk_vols[vi].name, &rsid);
                if (src == 0) {
                    memset(&pts, 0, sizeof pts);
                    src = tsdbc_query_points(c, rsid, soak_oracle_base_ts, soak_oracle_base_ts + SOAK_ORACLE_KEYS, &pts);
                }
                tsdbc_close(c);
                if (src == 0) {
                    qok = 1;
                    break;
                }
                free(pts.ts);
                free(pts.values);
                memset(&pts, 0, sizeof pts);
                usleep(150000);
            }
            if (!qok) {
                snprintf(detail, sizeof detail, "restore oracle query failed on %.64s", soak_bk_vols[vi].name);
                ok = 0;
                break;
            }
            uint32_t seen[SOAK_ORACLE_KEYS] = {0};
            uint8_t seen_present[SOAK_ORACLE_KEYS] = {0};
            for (size_t k = 0; k < pts.n && ok; k++) {
                int64_t off = pts.ts[k] - soak_oracle_base_ts;
                if (off < 0 || off >= SOAK_ORACLE_KEYS) {
                    snprintf(detail, sizeof detail, "restore oracle unexpected ts %" PRId64 " on %.64s",
                             pts.ts[k], soak_bk_vols[vi].name);
                    ok = 0;
                    break;
                }
                if (seen_present[off]) {
                    snprintf(detail, sizeof detail, "restore oracle duplicate ts %" PRId64 " on %.64s",
                             pts.ts[k], soak_bk_vols[vi].name);
                    ok = 0;
                    break;
                }
                double val = (double)pts.values[k];
                if (isnan(val) || !isfinite(val) || val < 0.0 || val > (double)UINT32_MAX || floor(val) != val) {
                    snprintf(detail, sizeof detail, "restore oracle invalid value %g at key %" PRId64 " on %.64s",
                             val, off, soak_bk_vols[vi].name);
                    ok = 0;
                    break;
                }
                seen_present[off] = 1;
                seen[off] = (uint32_t)val;
            }
            free(pts.ts);
            free(pts.values);
            if (!ok)
                break;
            for (int k = 0; k < SOAK_ORACLE_KEYS; k++) {
                uint32_t fl = soak_bk_vols[vi].floor_acked[k];
                uint32_t ce = soak_bk_vols[vi].ceil_inflight[k];
                if (fl > 0 && seen[k] < fl) {
                    snprintf(detail, sizeof detail, "restore oracle lost write on %.64s key %d: floor %" PRIu32 " > read %" PRIu32,
                             soak_bk_vols[vi].name, k, fl, seen[k]);
                    ok = 0;
                    break;
                }
                if (seen[k] > ce) {
                    snprintf(detail, sizeof detail, "restore oracle future/corrupt on %.64s key %d: read %" PRIu32 " > ceil %" PRIu32,
                             soak_bk_vols[vi].name, k, seen[k], ce);
                    ok = 0;
                    break;
                }
                if (fl > 0)
                    keys_verified++;
            }
            if (!ok)
                break;
            /* The arch series, whole: it has no retention, so it is what the backup must hold of settled, merged,
             * deleted and replaced rows (the stream rows of that day are long gone by retention). */
            char aname[96], aerr[256] = "";
            snprintf(aname, sizeof aname, "%.64s.arch", soak_bk_vols[vi].name);
            int arc = -1;
            for (int attempt = 0; attempt < 25 && arc < 0; attempt++) {
                tsdbc *c = NULL;
                if (tsdbc_connect("127.0.0.1", r_cports[(lidx + attempt) % r_nn], &c) != 0) {
                    usleep(100000);
                    continue;
                }
                tsdb_sid asid = 0;
                uint64_t got = 0;
                if (tsdbc_series_at(c, aname, soak_bk_vols[vi].name, &asid) == 0)
                    arc = soak_arch_verify(c, asid, soak_bk_vols[vi].name, aerr, sizeof aerr, &got);
                tsdbc_close(c);
                if (arc == 0)
                    arch_rows += got;
                else if (arc < 0)
                    usleep(150000);
            }
            if (arc != 0) {
                snprintf(detail, sizeof detail, "restore %s", arc == 1 ? aerr : "arch query failed");
                ok = 0;
                break;
            }
        }
        if (ok && keys_verified == 0) {
            snprintf(detail, sizeof detail, "restore oracle verified 0 acked keys");
            ok = 0;
        }
    }

    soak_stop_restore_cluster(r_pids, r_nn);
    rmtree(rdir);

    if (ok)
        snprintf(detail, sizeof detail, "id=%" PRIu64 ",vols=%d,keys=%d,arch_rows=%" PRIu64, soak_bk_id, soak_bk_nvols,
                 keys_verified, arch_rows);
    int64_t dur_s = (now_ms() - op_t0) / 1000;
    soak_emit_event("op", "restore-compare", "end", detail);
    soak_record_op("restore-compare", start_s, dur_s, ok, detail);
    printf("[soak-op] restore-compare %s (%" PRId64 " s, %s)\n", ok ? "PASS" : "FAIL", dur_s, detail);
    fflush(stdout);
}

static void soak_op_redundancy(int64_t t_start)
{
    int64_t op_t0 = now_ms();
    int64_t start_s = (op_t0 - t_start) / 1000;
    char detail[256] = "", peer[64], out[1024];
    int ok = 1;

    if (!ec_settles) {
        snprintf(detail, sizeof detail, "skipped (NO_EC=1)");
        soak_emit_event("op", "redundancy", "start", detail);
        soak_emit_event("op", "redundancy", "end", detail);
        soak_record_op("redundancy", start_s, 0, 1, detail);
        return;
    }

    int stor = 0;
    for (int i = 0; i < nn; i++)
        if (!nodes[i].dead_for_good && strcmp(nodes[i].role, "compute") != 0)
            stor++;

    int nvols = soak_nvols < SOAK_MAX_VOLS ? soak_nvols : SOAK_MAX_VOLS;
    if (nvols <= 0)
        return;

    int target_vi = -1;
    for (int vi = 0; vi < nvols; vi++) {
        if (!strcmp(soak_vols[vi].name, "soak_r3") && soak_vols[vi].ec_k == 0) {
            target_vi = vi;
            break;
        }
    }
    if (target_vi < 0) {
        for (int vi = 0; vi < nvols; vi++) {
            if (soak_vols[vi].ec_k == 0) {
                target_vi = vi;
                break;
            }
        }
    }
    int to_ec = 1;
    uint8_t want_k = 0, want_m = 0;
    if (target_vi >= 0) {
        if (stor >= 7) {
            want_k = 4;
            want_m = 2;
        } else if (stor >= 5) {
            want_k = 2;
            want_m = 2;
        } else {
            want_k = 2;
            want_m = 1;
        }
    } else {
        target_vi = 0;
        to_ec = 0;
    }

    struct soak_vol *sv = &soak_vols[target_vi];
    char target_spec[32], desc[128];
    if (to_ec) {
        snprintf(target_spec, sizeof target_spec, "ec=%u+%u", (unsigned)want_k, (unsigned)want_m);
        snprintf(desc, sizeof desc, "%.63s:replicas=%u->%.31s", sv->name, (unsigned)sv->replicas, target_spec);
    } else {
        snprintf(target_spec, sizeof target_spec, "replicas=3");
        snprintf(desc, sizeof desc, "%.63s:ec=%u+%u->replicas=3", sv->name, (unsigned)sv->ec_k, (unsigned)sv->ec_m);
    }

    printf("[soak-op] starting live redundancy conversion (%s)...\n", desc);
    fflush(stdout);
    soak_emit_event("op", "redundancy", "start", desc);

    (void)soak_wait_all_vols_healthy(30000);
    if (soak_alive_peer(-1, peer, sizeof peer) < 0) {
        snprintf(detail, sizeof detail, "no alive peer");
        ok = 0;
    } else {
        const char *argv[] = {"tsdb", "cluster", "volume", "redundancy", peer, sv->name,
                              target_spec, "--secret-file", secret_path, NULL};
        int crc = soak_run_cli(argv, out, sizeof out, 30);
        if (crc != 0) {
            snprintf(detail, sizeof detail, "redundancy cmd failed (rc=%d): %.120s", crc, out);
            ok = 0;
        }
    }

    if (ok) {
        int done = 0;
        int timeout_ms = seconds <= 300 ? 120000 : 600000;
        for (int64_t w0 = now_ms(); now_ms() - w0 < timeout_ms; usleep(250000)) {
            check_unexpected_exits();
            soak_maybe_sample();
            int rl = r9_find_raft_leader();
            struct view v;
            if (view_get(rl >= 0 ? rl : 0, &v, 2000) != 0)
                continue;
            const struct meta_volume *mv = meta_volume(&v.m, sv->number);
            if (mv && mv->conv.phase == META_CONV_NONE) {
                if (to_ec && mv->redundancy == META_RED_EC && mv->ec_k == want_k && mv->ec_m == want_m) {
                    sv->ec_k = want_k;
                    sv->ec_m = want_m;
                    sv->replicas = (uint8_t)(want_m + 1);
                    done = 1;
                } else if (!to_ec && mv->redundancy == META_RED_REPLICAS && mv->nrep == 3) {
                    sv->ec_k = 0;
                    sv->ec_m = 0;
                    sv->replicas = 3;
                    done = 1;
                }
            }
            view_free(&v);
            if (done)
                break;
        }
        if (!done) {
            snprintf(detail, sizeof detail, "%s did not finish conversion before timeout", desc);
            ok = 0;
        } else {
            snprintf(detail, sizeof detail, "%s", desc);
        }
    }

    int64_t dur_s = (now_ms() - op_t0) / 1000;
    soak_emit_event("op", "redundancy", "end", detail);
    soak_record_op("redundancy", start_s, dur_s, ok, detail);
    printf("[soak-op] redundancy %s (%" PRId64 " s, %s)\n", ok ? "PASS" : "FAIL", dur_s, detail);
    fflush(stdout);
}

static void soak_print_ops_summary(void)
{
    size_t pass = 0;
    for (size_t i = 0; i < soak_ops_n; i++)
        if (soak_ops_hist[i].ok)
            pass++;
    printf("jepsen-cluster: soak operations summary (total=%zu, pass=%zu, fail=%d):\n",
           soak_ops_n, pass, soak_ops_fail);
    for (size_t i = 0; i < soak_ops_n; i++) {
        const struct soak_op_rec *r = &soak_ops_hist[i];
        printf("  op #%zu: %-15s start=%" PRId64 "s duration=%" PRId64 "s %s (%s)\n",
               i + 1, r->kind, r->start_s, r->dur_s, r->ok ? "PASS" : "FAIL", r->detail);
    }
    fflush(stdout);
}

static int run_soak(void)
{
    soak_t0_ms = now_ms();
    soak_oracle_base_ts = soak_wall_ms();
    soak_arch_base_ts = soak_oracle_base_ts;
    snprintf(soak_csv_path, sizeof soak_csv_path, "%s/resources.csv", rundir);
    snprintf(soak_csv_opt_path, sizeof soak_csv_opt_path, "%s/resources.csv", opt_dir);
    snprintf(soak_events_path, sizeof soak_events_path, "%s/events.jsonl", opt_dir);
    snprintf(soak_ops_log_path, sizeof soak_ops_log_path, "%s/ops.log", opt_dir);
    snprintf(soak_done_path, sizeof soak_done_path, "%s/soak.done", opt_dir);
    snprintf(soak_bk_dir, sizeof soak_bk_dir, "%s/bktarget", opt_dir);
    (void)unlink(soak_done_path);

    int eff_prepare_s = soak_prepare_s >= 0 ? soak_prepare_s : 43200;
    int eff_backup_s = soak_backup_s >= 0 ? soak_backup_s : 21600;
    int eff_restore_s = soak_restore_s >= 0 ? soak_restore_s : 86400;
    int eff_redund_s = soak_redund_s >= 0 ? soak_redund_s
                                          : (seconds >= 7200 ? (int)rnd_range(3600, (uint64_t)(seconds - 3600)) : 0);
    if (eff_backup_s > 0)
        rmtree(soak_bk_dir);

    soak_events_fp = fopen(soak_events_path, "w");
    soak_ops_fp = fopen(soak_ops_log_path, "w");

    soak_csv_fp = fopen(soak_csv_path, "w");
    soak_csv_opt_fp = strcmp(soak_csv_opt_path, soak_csv_path) ? fopen(soak_csv_opt_path, "w") : NULL;
    if (soak_csv_fp) {
        fprintf(soak_csv_fp, "ts_s,node,incarnation,age_s,vm_rss_kb,fds,threads,roles\n");
        fflush(soak_csv_fp);
    }
    if (soak_csv_opt_fp) {
        fprintf(soak_csv_opt_fp, "ts_s,node,incarnation,age_s,vm_rss_kb,fds,threads,roles\n");
        fflush(soak_csv_opt_fp);
    }

    /* Post-formation: grab cluster UUID, wait for all disks, start EC/metrics poller, create volumes. */
    struct view v;
    if (view_get(0, &v, 5000) != 0)
        die(2, "soak: no STATUS of node 0 for cluster uuid");
    memcpy(ec_uuid, v.m.uuid, sizeof ec_uuid);
    view_free(&v);
    soak_wait_all_disks_registered(30000);
    ec_poller_start();
    rep_setup();
    soak_setup_vols();
    for (int vi = 0; vi < soak_nvols; vi++)
        soak_arch_load(&soak_vols[vi]);
    (void)soak_wait_all_vols_healthy(30000);
    snprintf(soak_targets_path, sizeof soak_targets_path, "%s/targets.json", opt_dir);
    soak_write_targets_json();

    atomic_store(&sampler_run, 1);
    pthread_create(&sampler_th, NULL, sampler, NULL);
    atomic_store(&soak_run, 1);
    for (int vi = 0; vi < soak_nvols; vi++)
        pthread_create(&soak_threads[soak_nthreads++], NULL, soak_ingest_worker, (void *)(intptr_t)vi);

    int elig[NRELEASE_SET];
    unsigned char elig_ran[NRELEASE_SET] = {0};
    int nelig = soak_pick_fault_idx(elig, NRELEASE_SET);
    if (soak_fault_s != 0 && !soak_only_rebuild()) { /* a soak without power and slow faults is not the one the design asks for: say so, never pass */
        int has_power = 0, has_slow = 0;
        for (int i = 0; i < nelig; i++) {
            has_power |= !strcmp(release_set[elig[i]].name, "power");
            has_slow |= !strcmp(release_set[elig[i]].name, "slow");
        }
        if (!has_power || !has_slow)
            die(2, "soak: the eligible faults lack %s%s%s: pass --crashfs build/libcrashfs.so and --outagefs "
                   "build/liboutagefs.so (tests/cluster/soak.sh does), or --soak-fault-s 0 for a run without faults",
                has_power ? "" : "power", !has_power && !has_slow ? " and " : "", has_slow ? "" : "slow");
    }
    char tbuf[32];
    soak_fmt_wall(tbuf, sizeof tbuf);
    if (soak_thp_off)
        printf("jepsen-cluster: transparent huge pages are \"always\" on this machine: the soak's servers run without them\n");
    printf("[%s] jepsen-cluster soak started: %d nodes (epoll), %d volumes, %d s, rate %d rows/s, "
           "sample %d s, fault interval %d s, prepare %d s, backup %d s, restore %d s, redund %d s, "
           "eligible release_set faults %d%s%s\n",
           tbuf, nn, soak_nvols, seconds, soak_rate, soak_sample_s, soak_fault_s,
           eff_prepare_s, eff_backup_s, eff_restore_s, eff_redund_s, nelig,
           soak_mutant[0] ? ", mutant " : "", soak_mutant);
    fflush(stdout);

    int64_t t_start = now_ms(), t_end = t_start + (int64_t)seconds * 1000LL;
    soak_sample_next_ms = t_start;
    int64_t next_log = t_start + (int64_t)soak_log_s * 1000LL;
    int64_t fault_gap_ms = soak_fault_s > 0 ? (int64_t)soak_fault_s * 1000LL
                                            : (soak_fault_s == 0 ? INT64_MAX / 4
                                                                 : (int64_t)rnd_range(1200, 2400) * 1000LL);
    int64_t next_fault = soak_fault_s == 0 ? INT64_MAX : (t_start + fault_gap_ms);
    int64_t next_prepare = eff_prepare_s > 0 ? t_start + (int64_t)eff_prepare_s * 1000LL : INT64_MAX;
    int64_t next_backup = eff_backup_s > 0 ? t_start + (int64_t)eff_backup_s * 1000LL : INT64_MAX;
    int64_t next_restore = eff_restore_s > 0 ? t_start + (int64_t)eff_restore_s * 1000LL : INT64_MAX;
    int64_t next_redund = eff_redund_s > 0 ? t_start + (int64_t)eff_redund_s * 1000LL : INT64_MAX;
    int redund_done = 0, backups = 0, restores = 0, prepares = 0;

    /* The operations take turns on this thread, so one that takes long (a restore on a slow disk) can use up the time of
     * the next. One that came due in time for the run (3 s before its end) is owed its first turn, and the run goes on
     * until it had it: a run that says PASS must not have left out an operation it was asked for without a word. Faults
     * and second turns are not owed. Each operation has its own bounds on time, so the extra time has one too. */
    for (;;) {
        int64_t now = now_ms();
        const int64_t last = t_end - 3000;
        const int owe_redund = eff_redund_s > 0 && !redund_done && next_redund <= last;
        const int owe_backup = eff_backup_s > 0 && !backups && next_backup <= last;
        const int owe_restore = eff_restore_s > 0 && !restores && soak_have_bk && next_restore <= last;
        const int owe_prepare = eff_prepare_s > 0 && !prepares && next_prepare <= last;
        if (now >= t_end && !owe_redund && !owe_backup && !owe_restore && !owe_prepare)
            break;
        check_unexpected_exits();
        soak_maybe_sample();
        now = now_ms();
        if (now >= next_log) {
            soak_log_state((now - t_start) / 1000);
            next_log = now + (int64_t)soak_log_s * 1000LL;
        }
        if (eff_redund_s > 0 && !redund_done && now >= next_redund && (now <= last || owe_redund)) {
            redund_done = 1;
            soak_op_redundancy(t_start);
            continue;
        }
        if (eff_backup_s > 0 && now >= next_backup && (now <= last || owe_backup)) {
            backups++;
            soak_op_backup(t_start);
            next_backup = now_ms() + (int64_t)eff_backup_s * 1000LL;
            continue;
        }
        if (eff_restore_s > 0 && soak_have_bk && now >= next_restore && (now <= last || owe_restore)) {
            restores++;
            soak_op_restore(t_start);
            next_restore = now_ms() + (int64_t)eff_restore_s * 1000LL;
            continue;
        }
        if (eff_prepare_s > 0 && now >= next_prepare && (now <= last || owe_prepare)) {
            prepares++;
            soak_op_prepare(t_start);
            next_prepare = now_ms() + (int64_t)eff_prepare_s * 1000LL;
            continue;
        }
        if (soak_fault_s != 0 && now >= next_fault && (t_end - now) >= 3000) {
            int64_t nd_need = soak_nodedown_hold_ms() + 2000LL;
            int do_nodedown = (soak_faults_run == 0 && (t_end - now) >= nd_need) ||
                              (nelig == 0 && (t_end - now) >= nd_need) ||
                              (!soak_only_rebuild() && (t_end - now) >= nd_need && (rnd() % (uint64_t)(nelig + 1)) == 0);
            if (do_nodedown) {
                char fts[32];
                soak_fmt_wall(fts, sizeof fts);
                printf("[%s] soak: fault #%u: nodedown\n", fts, soak_faults_run + 1);
                fflush(stdout);
                effect_seen = 0;
                soak_faults_run++;
                soak_emit_event("fault", "nodedown", "start", "sustained member kill");
                soak_nem_nodedown();
                soak_emit_event("fault", "nodedown", "end", "");
                if (!effect_seen)
                    die(1, "soak: fault nodedown had no effect");
            } else if (nelig > 0) {
                /* a first pass over the eligible faults, each once, in random order: a long soak draws every one of them
                 * (a draw with replacement from 13 over the 72 h would too, a short one would not), then it draws freely */
                int unran = 0;
                for (int q = 0; q < nelig; q++)
                    unran += !elig_ran[q];
                int pick = (int)(rnd() % (uint64_t)nelig);
                if (unran > 0) {
                    int want = (int)(rnd() % (uint64_t)unran);
                    for (int q = 0; q < nelig; q++)
                        if (!elig_ran[q] && want-- == 0) {
                            pick = q;
                            break;
                        }
                }
                elig_ran[pick] = 1;
                int ridx = elig[pick];
                const struct release_nem *e = &release_set[ridx];
                const struct nem_entry *ne = nem_dispatch_find(e->name);
                if (ne) {
                    char fts[32];
                    soak_fmt_wall(fts, sizeof fts);
                    printf("[%s] soak: fault #%u: %s (step %s)\n", fts, soak_faults_run + 1, e->name, e->step);
                    fflush(stdout);
                    effect_seen = 0;
                    faults[ne->fault_idx]++;
                    soak_faults_run++;
                    soak_emit_event("fault", e->name, "start", e->step);
                    ne->fn();
                    if (!effect_seen) {
                        printf("[%s] soak: fault %s skipped (precondition not ready); running kill fallback\n", fts, e->name);
                        fflush(stdout);
                        nem_kill();
                        if (!effect_seen)
                            die(1, "soak: fault %s (and kill fallback) had no effect", e->name);
                    }
                    settle(ne->settle_msg);
                    (void)rep_sync_members();
                    soak_emit_event("fault", e->name, "end", "");
                }
            }
            int64_t gap = soak_fault_s > 0 ? (int64_t)soak_fault_s * 1000LL
                                           : (int64_t)rnd_range(1200, 2400) * 1000LL;
            next_fault = now_ms() + gap;
        }
        usleep(100000);
    }

    net_heal();
    for (int i = 0; i < nn; i++) {
        if (nodes[i].dead_for_good)
            continue;
        pid_t pid;
        node_snap(i, &pid, NULL, NULL);
        if (pid > 0 && nodes[i].paused)
            pause_node(i, 0);
        else if (pid <= 0)
            restart_node(i);
    }
    settle("soak final heal");
    atomic_store(&soak_run, 0);
    for (int i = 0; i < soak_nthreads; i++)
        pthread_join(soak_threads[i], NULL);
    hold_ms(1000);
    soak_sample_once();
    for (int vi = 0; vi < soak_nvols; vi++)
        soak_verify_vol(vi, 1);
    soak_log_state((now_ms() - t_start) / 1000);

    atomic_store(&sampler_run, 0);
    pthread_join(sampler_th, NULL);

    if (soak_csv_fp) {
        fclose(soak_csv_fp);
        soak_csv_fp = NULL;
    }
    if (soak_csv_opt_fp) {
        fclose(soak_csv_opt_fp);
        soak_csv_opt_fp = NULL;
    }

    int rc = 0;
    unsigned terms = 0, changes = 0;
    if (check_election_safety(&terms, &changes)) {
        fprintf(stderr, "jepsen-cluster: FAIL: soak election safety violated\n");
        rc = 1;
    }
    if (atomic_load(&soak_oracle_bad) > 0) {
        fprintf(stderr, "jepsen-cluster: FAIL: %s\n", soak_oracle_msg);
        rc = 1;
    }
    if (atomic_load(&soak_oracle_checks) == 0) {
        fprintf(stderr, "jepsen-cluster: FAIL: soak performed 0 oracle verifications\n");
        rc = 1;
    }
    printf("jepsen-cluster: soak rows check: %" PRIu64 " window reads, %" PRIu64 " rows verified, %" PRIu64
           " skipped (clock ceiling %s)\n",
           atomic_load(&soak_rows_checks), atomic_load(&soak_rows_rows), atomic_load(&soak_rows_skipped),
           atomic_load(&soak_clock_ceiling_ms) ? "raised by a forward clock jump" : "not raised");
    for (int vi = 0; vi < soak_nvols; vi++)
        if (atomic_load(&soak_vols[vi].rows_checks) == 0 && !atomic_load(&soak_clock_ceiling_ms)) {
            /* a window that was never read is a rows check that never ran (the arch rows count into the total below):
             * with a forward clock jump the stream is out of the check for as long as the retention clock is ahead */
            fprintf(stderr, "jepsen-cluster: FAIL: soak rows check read no window of volume %s (%" PRIu64 " skipped)\n",
                    soak_vols[vi].name, (uint64_t)atomic_load(&soak_vols[vi].rows_skipped));
            rc = 1;
        }
    if (atomic_load(&soak_rows_rows) == 0) {
        fprintf(stderr, "jepsen-cluster: FAIL: soak rows check verified 0 rows (stream, bulk and arch series)\n");
        rc = 1;
    }
    if (soak_metrics_scrapes_ok == 0) {
        fprintf(stderr, "jepsen-cluster: FAIL: soak performed 0 successful /metrics scrapes\n");
        rc = 1;
    }
    if (soak_bounds_bad) {
        fprintf(stderr, "jepsen-cluster: FAIL: soak bounds check: %s\n", soak_bounds_msg);
        rc = 1;
    }
    int64_t dw = soak_disk_warmup_s();
    for (int vi = 0; vi < soak_nvols; vi++) {
        if (soak_vols[vi].disk_growth_bad) {
            fprintf(stderr, "jepsen-cluster: FAIL: %s\n", soak_vols[vi].disk_growth_msg);
            rc = 1;
        }
        if ((int64_t)seconds >= dw + (int64_t)soak_sample_s && soak_vols[vi].post_warmup_samples < 2) {
            fprintf(stderr,
                    "jepsen-cluster: FAIL: soak volume %s had only %d post-warmup /metrics disk sample(s) (expected >= 2)\n",
                    soak_vols[vi].name, soak_vols[vi].post_warmup_samples);
            rc = 1;
        }
        if (atomic_load(&soak_vols[vi].ingested_rows) == 0) {
            fprintf(stderr, "jepsen-cluster: FAIL: soak volume %s ingested 0 rows\n", soak_vols[vi].name);
            rc = 1;
        }
    }
    {
        char rerr[512] = "";
        int rrc = soak_check_csv_internal(soak_csv_path, 0, NULL, rerr, sizeof rerr);
        if (rrc != 0) {
            fprintf(stderr, "jepsen-cluster: FAIL: soak resource drift: %s\n", rerr);
            rc = 1;
        }
    }
    if (ec_div_check())
        rc = 1;
    if (atomic_load(&r9_local_faults) > 0) {
        fprintf(stderr, "jepsen-cluster: FAIL: %s\n", r9_local_fault_msg);
        rc = 1;
    }
    if (soak_ops_fail > 0) {
        fprintf(stderr, "jepsen-cluster: FAIL: %d scheduled soak operation(s) failed\n", soak_ops_fail);
        rc = 1;
    }
    soak_print_ops_summary();
    soak_emit_event("lifecycle", "soak_shutdown", "start", "stopping cluster");
    if (soak_events_fp) {
        fclose(soak_events_fp);
        soak_events_fp = NULL;
    }
    if (soak_ops_fp) {
        fclose(soak_ops_fp);
        soak_ops_fp = NULL;
    }
    {
        FILE *df = fopen(soak_done_path, "w");
        if (df) {
            fprintf(df, "rc=%d\n", rc);
            fclose(df);
        }
    }
    free(soak_ops_hist);
    soak_ops_hist = NULL;
    soak_ops_n = soak_ops_cap = 0;

    int unclean = stop_nodes_par();
    if (unclean)
        rc = 1;
    atomic_store(&stopping, 1);
    printf("jepsen-cluster: soak %s (seed %" PRIu64 ", resources %s)\n",
           rc ? "FAILED" : "ok", seed, soak_csv_opt_path);
    if (!rc && !getenv("JEPSEN_KEEP"))
        rmtree(rundir);
    else if (rc)
        fprintf(stderr, "  logs and state kept in %s\n", rundir);
    return rc;
}

static void usage(void)
{
    fprintf(stderr, "usage: jepsen_cluster --dir DIR [--nodes 5] [--geometry 4+2|8+2|8+4|16+4|r3] [--seconds 30] [--seed N]\n"
                    "         [--nemesis kill,partition,pause,midcommit,power,fwdstall,kill2,slow,longdown,rebuild,churn,\n"
                    "                    partial,diskloss,rot,rotparity,rotcold,rotthenm,mfail,m1,stripeset (with --ec),\n"
                    "                    rotyoung,rdma-qperr,out,back,two,slowloss,hold,full,backup,clockjump,\n"
                    "                    hddeio,nvmestuck,diskback,nvmefill (with --disks),upgrade] [--ec K+M]\n"
                    "         [--bin-for N PATH] (0-based node N, default build/tsdbd)\n"
                    "         [--upgrade-bin PATH] [--upgrade-cli PATH]\n"
                    "         [--disks nvme,nvme,hdd,hdd] [--hdd-dir DIR] [--hdd-slow-ms 4] [--hdd-rate-mb 150]\n"
                    "         [--diskback-hold-s S] [--rebuild-after-s S]\n"
                    "         [--convert A:B] [--convert-at 30] [--convert-timeout-s 90]\n"
                    "         [--workload meta,kv-local|kv|kv-via|classes|users|lossy] [--auth] [--retain-s S]\n"
                    "         [--peer-rdma auto|on|off] [--peer-rdma-pool-mb N] [--peer-rdma-device DEV[:PORT]]\n"
                    "         [--crashfs build/libcrashfs.so] [--outagefs build/liboutagefs.so]\n"
                    "         [--clockjump build/libclockjump.so] [--mutant NAME]\n"
                    "         [--soak HOURS] [--soak-seconds S] [--soak-nodes N] [--rate R]\n"
                    "         [--soak-fault-s S] [--soak-sample-s S] [--soak-log-s S]\n"
                    "         [--soak-prepare-s S] [--soak-backup-s S] [--soak-restore-s S] [--soak-redund-s S]\n"
                    "         [--soak-mutant leakseries|lostwrite|noretention|slowwrite|slowread|slowwrite,slowread|nowindow|onlyrebuild|rebuildmoved] [--soak-check-csv FILE]\n"
                    "         | --selftest-replicas | --selftest-checker | --built-nemeses\n"
                    "         | --release-set [--check] [--check-built]\n");
    exit(2);
}

static int check_limits(int nodes_n, const char *dir)
{
    /* File descriptors: proxy holds full-mesh peer links (~4k sockets at 22 nodes) + listeners + client sockets; each
     * tsdbd inherits this limit (~650 FDs at 22 nodes). */
    rlim_t need_fds = (rlim_t)(nodes_n > 8 ? (nodes_n * nodes_n * 12 + 1024) : 1024);
    if (nodes_n > 8 && need_fds < 8192)
        need_fds = 8192;
    struct rlimit rl;
    if (getrlimit(RLIMIT_NOFILE, &rl) == 0 && rl.rlim_cur < need_fds) {
        rlim_t want = (rl.rlim_max == RLIM_INFINITY || need_fds <= rl.rlim_max) ? need_fds : rl.rlim_max;
        if (want > rl.rlim_cur) {
            struct rlimit nr = {want, rl.rlim_max};
            (void)setrlimit(RLIMIT_NOFILE, &nr);
            (void)getrlimit(RLIMIT_NOFILE, &rl);
        }
        if (rl.rlim_cur < need_fds) {
            fprintf(stderr, "jepsen-cluster: refused: open descriptor limit RLIMIT_NOFILE is %llu (hard %llu), "
                            "%d nodes need at least %llu (raise with ulimit -n)\n",
                    (unsigned long long)rl.rlim_cur, (unsigned long long)rl.rlim_max, nodes_n,
                    (unsigned long long)need_fds);
            return -1;
        }
    }
    /* Memory: check RLIMIT_AS and /proc/meminfo MemAvailable against a conservative per-node floor. */
    uint64_t need_mb = (uint64_t)nodes_n * 64;
    if (getrlimit(RLIMIT_AS, &rl) == 0 && rl.rlim_cur != RLIM_INFINITY && rl.rlim_cur < (256ULL << 20)) {
        fprintf(stderr, "jepsen-cluster: refused: address space limit RLIMIT_AS is %llu MiB, need at least 256 MiB\n",
                (unsigned long long)(rl.rlim_cur >> 20));
        return -1;
    }
    FILE *mf = fopen("/proc/meminfo", "r");
    if (mf) {
        char ln[256];
        uint64_t avail_kb = 0, free_kb = 0;
        while (fgets(ln, sizeof ln, mf)) {
            unsigned long long v = 0;
            if (sscanf(ln, "MemAvailable: %llu kB", &v) == 1)
                avail_kb = (uint64_t)v;
            else if (sscanf(ln, "MemFree: %llu kB", &v) == 1)
                free_kb = (uint64_t)v;
        }
        fclose(mf);
        uint64_t mb = (avail_kb ? avail_kb : free_kb) / 1024;
        if (mb && mb < need_mb) {
            fprintf(stderr, "jepsen-cluster: refused: only %" PRIu64 " MiB RAM available, %d nodes need at least "
                            "%" PRIu64 " MiB\n", mb, nodes_n, need_mb);
            return -1;
        }
    }
    /* Scratch space: check free space under opt_dir (default /var/tmp). */
    struct statvfs sv;
    if (dir && statvfs(dir, &sv) == 0) {
        uint64_t avail_mb = ((uint64_t)sv.f_bavail * (uint64_t)sv.f_frsize) >> 20;
        uint64_t need_disk_mb = (uint64_t)nodes_n * 32;
        if (avail_mb < need_disk_mb) {
            fprintf(stderr, "jepsen-cluster: refused: only %" PRIu64 " MiB free on %s, %d nodes need at least "
                            "%" PRIu64 " MiB\n", avail_mb, dir, nodes_n, need_disk_mb);
            return -1;
        }
    }
    return 0;
}

int main(int argc, char **argv)
{
    int64_t wall_t0 = now_ms();
    unsigned long long ct_drops0 = th_conntrack_drops();
    signal(SIGPIPE, SIG_IGN);
    int self_replicas = 0, self_checker = 0, nodes_set = 0, workload_set = 0;
    int opt_release_set = 0, opt_release_check = 0, opt_release_check_built = 0;
    for (int a = 1; a < argc; a++) {
        const char *k = argv[a];
        if (!strcmp(k, "--selftest-replicas"))
            self_replicas = 1;
        else if (!strcmp(k, "--selftest-checker"))
            self_checker = 1;
        else if (!strcmp(k, "--auth"))
            want_auth = 1;
        else if (!strcmp(k, "--release-set"))
            opt_release_set = 1;
        else if (!strcmp(k, "--check"))
            opt_release_check = 1;
        else if (!strcmp(k, "--check-built"))
            opt_release_check_built = 1;
        else if (!strcmp(k, "--built-nemeses")) { /* R4's nemeses that can run now (the Makefile's loops take them from here) */
            for (int j = 0; j < NR4NEM; j++)
                if (r4nem[j].built || getenv("JEPSEN_R4_TRY"))
                    printf("%s%s", j ? " " : "", r4nem[j].name);
            printf("\n");
            return 0;
        }
        else if (!strcmp(k, "--bin-for")) {
            if (a + 2 >= argc)
                usage();
            char *end = NULL;
            long idx = strtol(argv[a + 1], &end, 10);
            if (!argv[a + 1][0] || !end || *end != '\0' || idx < 0 || idx >= MAXN) {
                fprintf(stderr, "jepsen-cluster: --bin-for %s: expected 0-based node index 0..%d\n", argv[a + 1], MAXN - 1);
                return 2;
            }
            const char *p = argv[a + 2];
            if (!p[0] || strlen(p) >= sizeof nodes[idx].bin_path) {
                fprintf(stderr, "jepsen-cluster: --bin-for %ld: invalid binary path\n", idx);
                return 2;
            }
            snprintf(nodes[idx].bin_path, sizeof nodes[idx].bin_path, "%s", p);
            a += 2;
        }
        else if (a + 1 >= argc)
            usage();
        else if (!strcmp(k, "--upgrade-bin")) {
            if (strlen(argv[a + 1]) >= sizeof opt_upgrade_bin) {
                fprintf(stderr, "jepsen-cluster: --upgrade-bin path too long\n");
                return 2;
            }
            snprintf(opt_upgrade_bin, sizeof opt_upgrade_bin, "%s", argv[++a]);
        } else if (!strcmp(k, "--upgrade-cli")) {
            if (strlen(argv[a + 1]) >= sizeof opt_upgrade_cli) {
                fprintf(stderr, "jepsen-cluster: --upgrade-cli path too long\n");
                return 2;
            }
            snprintf(opt_upgrade_cli, sizeof opt_upgrade_cli, "%s", argv[++a]);
        }
        else if (!strcmp(k, "--dir"))
            opt_dir = argv[++a];
        else if (!strcmp(k, "--nodes")) {
            nn = atoi(argv[++a]);
            nodes_set = 1;
        }
        else if (!strcmp(k, "--seconds"))
            seconds = atoi(argv[++a]);
        else if (!strcmp(k, "--seed"))
            seed = strtoull(argv[++a], NULL, 10);
        else if (!strcmp(k, "--crashfs"))
            crashfs_so = argv[++a];
        else if (!strcmp(k, "--outagefs"))
            outagefs_so = argv[++a];
        else if (!strcmp(k, "--clockjump"))
            clockjump_so = argv[++a];
        else if (!strcmp(k, "--retain-s"))
            opt_retain_s = atoi(argv[++a]);
        else if (!strcmp(k, "--mutant"))
            mutant = argv[++a];
        else if (!strcmp(k, "--peer-rdma")) {
            opt_peer_rdma = argv[++a];
            if (strcmp(opt_peer_rdma, "auto") && strcmp(opt_peer_rdma, "on") && strcmp(opt_peer_rdma, "off")) {
                fprintf(stderr, "jepsen-cluster: --peer-rdma %s: expected auto, on or off\n", opt_peer_rdma);
                return 2;
            }
        } else if (!strcmp(k, "--peer-rdma-pool-mb")) {
            opt_peer_rdma_pool_mb = atoi(argv[++a]);
            if (opt_peer_rdma_pool_mb < 1 || opt_peer_rdma_pool_mb > 16384) {
                fprintf(stderr, "jepsen-cluster: --peer-rdma-pool-mb must be 1 to 16384\n");
                return 2;
            }
        } else if (!strcmp(k, "--peer-rdma-device")) {
            opt_peer_rdma_dev = argv[++a];
        } else if (!strcmp(k, "--geometry")) { /* R9 D24 convenience flag: sets nodes and --ec + scaled init timers */
            const char *g = argv[++a];
            snprintf(opt_geometry, sizeof opt_geometry, "%s", g);
            if (!strcmp(g, "4+2")) {
                want_ec_k = 4; want_ec_m = 2; if (!nodes_set) nn = 7;
            } else if (!strcmp(g, "8+2")) {
                want_ec_k = 8; want_ec_m = 2; if (!nodes_set) nn = 11;
            } else if (!strcmp(g, "8+4")) {
                want_ec_k = 8; want_ec_m = 4; if (!nodes_set) nn = 13;
            } else if (!strcmp(g, "16+4")) {
                want_ec_k = 16; want_ec_m = 4; if (!nodes_set) nn = 21;
            } else if (!strcmp(g, "r3")) {
                want_ec_k = 0; want_ec_m = 0; if (!nodes_set) nn = 5;
            } else {
                fprintf(stderr, "jepsen-cluster: --geometry %s: expected 4+2, 8+2, 8+4, 16+4 or r3\n", g);
                return 2;
            }
        } else if (!strcmp(k, "--disks")) { /* R13 (§15.9, D21): per-node disk classes (e.g. nvme,nvme,hdd,hdd) */
            if (a + 1 >= argc || r13_parse_disks(argv[++a]) != 0) {
                fprintf(stderr, "jepsen-cluster: --disks expects 1..%d comma-separated classes (nvme,ssd,hdd)\n",
                        R13_MAX_DISKS);
                return 2;
            }
        } else if (!strcmp(k, "--hdd-dir")) {
            if (a + 1 >= argc)
                usage();
            opt_hdd_dir = argv[++a];
        } else if (!strcmp(k, "--hdd-slow-ms")) {
            if (a + 1 >= argc)
                usage();
            opt_hdd_slow_ms = atoi(argv[++a]);
            if (opt_hdd_slow_ms < 0 || opt_hdd_slow_ms > 5000) {
                fprintf(stderr, "jepsen-cluster: --hdd-slow-ms must be 0 to 5000\n");
                return 2;
            }
        } else if (!strcmp(k, "--hdd-rate-mb")) {
            if (a + 1 >= argc)
                usage();
            opt_hdd_rate_mb = strtod(argv[++a], NULL);
            if (!(opt_hdd_rate_mb >= 0.0) || opt_hdd_rate_mb > 1e6) {
                fprintf(stderr, "jepsen-cluster: --hdd-rate-mb must be >= 0\n");
                return 2;
            }
        } else if (!strcmp(k, "--diskback-hold-s")) {
            if (a + 1 >= argc)
                usage();
            opt_diskback_hold_s = atoi(argv[++a]);
            if (opt_diskback_hold_s < 1 || opt_diskback_hold_s > 86400) {
                fprintf(stderr, "jepsen-cluster: --diskback-hold-s must be 1 to 86400\n");
                return 2;
            }
        } else if (!strcmp(k, "--rebuild-after-s")) {
            if (a + 1 >= argc)
                usage();
            opt_rebuild_after_s = atoi(argv[++a]);
            if (opt_rebuild_after_s < 5 || opt_rebuild_after_s > 86400) {
                fprintf(stderr, "jepsen-cluster: --rebuild-after-s must be 5 to 86400\n");
                return 2;
            }
        } else if (!strcmp(k, "--ec")) { /* K+M: kvr is an erasure-coded volume (cluster_ec.h) */
            if (a + 1 >= argc || sscanf(argv[++a], "%d+%d", &want_ec_k, &want_ec_m) != 2 || want_ec_k < 1 ||
                want_ec_k > META_EC_K_MAX || want_ec_m < 1 || want_ec_m > META_EC_M_MAX) {
                fprintf(stderr, "jepsen-cluster: --ec K+M: K 1 to %d and M 1 to %d (kvr has m + 1 log replicas)\n",
                        META_EC_K_MAX, META_EC_M_MAX);
                return 2;
            }
        } else if (!strcmp(k, "--convert")) { /* R10: live redundancy conversion A:B on kvr (cluster_r10.h) */
            if (a + 1 >= argc || r10_parse_convert(argv[++a]) != 0) {
                fprintf(stderr, "jepsen-cluster: --convert A:B expects distinct replicas=N or K+M endpoints "
                                "(e.g. replicas=3:4+2, 4+2:4+3, 4+2:replicas=3)\n");
                return 2;
            }
        } else if (!strcmp(k, "--convert-at")) {
            if (a + 1 >= argc)
                usage();
            r10_convert_at_s = atoi(argv[++a]);
            if (r10_convert_at_s < 1 || r10_convert_at_s > 3600) {
                fprintf(stderr, "jepsen-cluster: --convert-at must be 1 to 3600\n");
                return 2;
            }
        } else if (!strcmp(k, "--convert-timeout-s")) {
            if (a + 1 >= argc)
                usage();
            r10_convert_timeout_s = atoi(argv[++a]);
            if (r10_convert_timeout_s < 5 || r10_convert_timeout_s > 600) {
                fprintf(stderr, "jepsen-cluster: --convert-timeout-s must be 5 to 600\n");
                return 2;
            }
        }
        else if (!strcmp(k, "--nemesis") || !strcmp(k, "--workload")) {
            int nem = !strcmp(k, "--nemesis");
            char list[256];
            snprintf(list, sizeof list, "%s", argv[++a]);
            if (nem)
                nemeses = 0;
            else {
                want_meta = want_kv = want_lossy = 0;
                workload_set = 1;
            }
            for (char *t = strtok(list, ","); t; t = strtok(NULL, ",")) {
                if (nem) {
                    const struct nem_entry *ne = nem_dispatch_find(t);
                    if (ne)
                        nemeses |= ne->bit;
                    else if (!strcmp(t, "none"))
                        nemeses |= 0;
                    else
                        usage();
                } else if (!strcmp(t, "meta"))
                    want_meta = 1;
                else if (!strcmp(t, "kv-local"))
                    want_kv = 1;
                else if (!strcmp(t, "kv"))
                    want_rep = 1;
                else if (!strcmp(t, "kv-via"))
                    want_rep = want_via = 1;
                else if (!strcmp(t, "classes"))
                    want_rep = want_classes = 1;
                else if (!strcmp(t, "users"))
                    want_users = want_auth = 1;
                else if (!strcmp(t, "lossy"))
                    want_lossy = 1;
                else
                    usage();
            }
        } else if (!strcmp(k, "--soak")) {
            soak_on = 1;
            char *end = NULL;
            soak_hours = strtod(argv[++a], &end);
            if (!end || *end != '\0' || !(soak_hours >= 0.0) || soak_hours > 1000.0) {
                fprintf(stderr, "jepsen-cluster: --soak expects hours >= 0 (e.g. 72)\n");
                return 2;
            }
        } else if (!strcmp(k, "--soak-seconds")) {
            soak_on = 1;
            soak_seconds = atoi(argv[++a]);
            if (soak_seconds < 1 || soak_seconds > 86400 * 30) {
                fprintf(stderr, "jepsen-cluster: --soak-seconds must be 1 to 2592000\n");
                return 2;
            }
        } else if (!strcmp(k, "--soak-nodes")) {
            nn = atoi(argv[++a]);
            nodes_set = 1;
            if (nn < 3 || nn > MAXN) {
                fprintf(stderr, "jepsen-cluster: --soak-nodes must be 3 to %d\n", MAXN);
                return 2;
            }
        } else if (!strcmp(k, "--rate")) {
            soak_rate = atoi(argv[++a]);
            if (soak_rate < 1 || soak_rate > 10000000) {
                fprintf(stderr, "jepsen-cluster: --rate must be 1 to 10000000\n");
                return 2;
            }
        } else if (!strcmp(k, "--soak-fault-s")) {
            soak_fault_s = atoi(argv[++a]);
            if (soak_fault_s < 0 || soak_fault_s > 86400) {
                fprintf(stderr, "jepsen-cluster: --soak-fault-s must be 0 to 86400\n");
                return 2;
            }
        } else if (!strcmp(k, "--soak-sample-s")) {
            soak_sample_s = atoi(argv[++a]);
            if (soak_sample_s < 1 || soak_sample_s > 86400) {
                fprintf(stderr, "jepsen-cluster: --soak-sample-s must be 1 to 86400\n");
                return 2;
            }
        } else if (!strcmp(k, "--soak-log-s")) {
            soak_log_s = atoi(argv[++a]);
            if (soak_log_s < 1 || soak_log_s > 86400) {
                fprintf(stderr, "jepsen-cluster: --soak-log-s must be 1 to 86400\n");
                return 2;
            }
        } else if (!strcmp(k, "--soak-prepare-s")) {
            if (a + 1 >= argc)
                usage();
            soak_prepare_s = atoi(argv[++a]);
            if (soak_prepare_s < 0 || soak_prepare_s > 604800) {
                fprintf(stderr, "jepsen-cluster: --soak-prepare-s must be 0 to 604800\n");
                return 2;
            }
        } else if (!strcmp(k, "--soak-backup-s")) {
            if (a + 1 >= argc)
                usage();
            soak_backup_s = atoi(argv[++a]);
            if (soak_backup_s < 0 || soak_backup_s > 604800) {
                fprintf(stderr, "jepsen-cluster: --soak-backup-s must be 0 to 604800\n");
                return 2;
            }
        } else if (!strcmp(k, "--soak-restore-s")) {
            if (a + 1 >= argc)
                usage();
            soak_restore_s = atoi(argv[++a]);
            if (soak_restore_s < 0 || soak_restore_s > 604800) {
                fprintf(stderr, "jepsen-cluster: --soak-restore-s must be 0 to 604800\n");
                return 2;
            }
        } else if (!strcmp(k, "--soak-redund-s")) {
            if (a + 1 >= argc)
                usage();
            soak_redund_s = atoi(argv[++a]);
            if (soak_redund_s < 0 || soak_redund_s > 604800) {
                fprintf(stderr, "jepsen-cluster: --soak-redund-s must be 0 to 604800\n");
                return 2;
            }
        } else if (!strcmp(k, "--soak-mutant")) {
            soak_mutant = argv[++a];
        } else if (!strcmp(k, "--soak-check-csv")) {
            soak_check_csv = argv[++a];
        } else
            usage();
    }
    if (!soak_mutant[0] && getenv("TSDB_SOAK_MUTANT"))
        soak_mutant = getenv("TSDB_SOAK_MUTANT");
    if (soak_mutant[0] && strcmp(soak_mutant, "leakseries") && strcmp(soak_mutant, "lostwrite") &&
        strcmp(soak_mutant, "noretention") && strcmp(soak_mutant, "slowwrite") && strcmp(soak_mutant, "slowread") &&
        strcmp(soak_mutant, "slowwrite,slowread") && strcmp(soak_mutant, "smallring") && strcmp(soak_mutant, "nowindow") &&
        !soak_only_rebuild()) {
        fprintf(stderr, "jepsen-cluster: --soak-mutant %s: expected leakseries, lostwrite, noretention, slowwrite, slowread, "
                "slowwrite,slowread, smallring, nowindow, onlyrebuild or rebuildmoved\n", soak_mutant);
        return 2;
    }
    if (soak_check_csv)
        return soak_check_csv_file(soak_check_csv);
    if ((opt_release_check || opt_release_check_built) && !opt_release_set) {
        fprintf(stderr, "jepsen-cluster: --check and --check-built require --release-set\n");
        return 2;
    }
    if (opt_release_set)
        return run_release_set(opt_release_check, opt_release_check_built);
    /* Planted: every tsdbd loses 4 MB a second. The mutant used to create series with long names, one after the other, each
     * of them waiting for the disk: where a sync is slow a run of 22 s grew by less than the 8 MiB that a short run may,
     * and the check passed it (2026-12-25). */
    if (soak_on && !strcmp(soak_mutant, "leakseries"))
        setenv("TSDBD_TEST_LEAK_KB_S", "4096", 1);
    if (soak_on) {
        if (!nodes_set)
            nn = 22;
        if (soak_seconds > 0)
            seconds = soak_seconds;
        else if (soak_hours > 0.0)
            seconds = (int)(soak_hours * 3600.0 + 0.5);
        else
            seconds = 72 * 3600;
        if (seconds < 1)
            seconds = 1;
        if (seconds <= 60) {
            soak_partition_ms = 2000;
            soak_retain_ms = 6000; /* less SOAK_ROWS_SKEW_MS and SOAK_ROWS_LAG_MS: windows of 2.8 s */
        } else if (seconds <= 600) {
            soak_partition_ms = 5000;
            soak_retain_ms = 10000;
        } else if (seconds <= 3600) {
            soak_partition_ms = 60000;
            soak_retain_ms = 300000;
        } else {
            soak_partition_ms = 600000;
            soak_retain_ms = 3600000;
        }
        if (soak_retain_ms / 1000 * 20 + 4096 > (int64_t)soak_rec_max)
            soak_rec_max = (size_t)(soak_retain_ms / 1000 * 20 + 4096);
        if (!strcmp(soak_mutant, "smallring"))
            soak_rec_max = 24; /* about 2 s of a worker's records, less than the shortest retention (6 s) */
        want_meta = 1;
        want_rep = 1;
        want_kv = 0;
        nemeses = 0;
        ec_detect();
        soak_pick_kvr_geom(nn, &want_ec_k, &want_ec_m, &rep_n);
    }
    if (r10_convert_on) {
        if (want_ec_k || opt_geometry[0]) {
            fprintf(stderr, "jepsen-cluster: --convert cannot be combined with --ec or --geometry\n");
            return 2;
        }
        if (!want_rep || want_kv) {
            fprintf(stderr, "jepsen-cluster: --convert needs the workload kv, kv-via or classes (and not kv-local)\n");
            return 2;
        }
        if (!nodes_set) {
            int def_n = r10_min_nodes + 1;
            if (def_n < 7)
                def_n = 7;
            nn = def_n;
        } else if (nn < r10_min_nodes) {
            fprintf(stderr, "jepsen-cluster: --convert %s needs --nodes of at least %d\n", r10_spec, r10_min_nodes);
            return 2;
        }
        if (r10_src.redundancy == META_RED_EC) {
            want_ec_k = r10_src.ec_k;
            want_ec_m = r10_src.ec_m;
        }
        rep_n = (int)r10_src.replicas;
        if (r10_need_ec) {
            ec_detect();
            if (!ec_settles) {
                fprintf(stderr, "jepsen-cluster: --convert %s requires a tsdbd built with TSDB_EC\n", r10_spec);
                return 2;
            }
        }
    }
    if (want_ec_k && !nodes_set && !opt_geometry[0] && !r10_convert_on)
        nn = want_ec_k + want_ec_m + 1;
    if (nn < 3 || nn > MAXN || seconds < 1)
        usage();
    if ((nemeses & N_POWER) && !crashfs_so) {
        fprintf(stderr, "jepsen-cluster: the power nemesis needs --crashfs\n");
        return 2;
    }
    for (int k = 0; k < NCPS; k++) {
        int known = 0;
        for (int j = 0; j < CRASH_POINT_COUNT; j++)
            known |= !strcmp(cps[k].name, crash_point_names[j]);
        if (!known)
            die(2, "crash point %s is not in server/crashpt.h", cps[k].name);
    }
    if (!strcmp(mutant, "bumpearly"))
        setenv("TSDB_CLUSTER_MUTANT", "bumpearly", 1);
    if (want_kv && (want_rep || want_lossy)) {
        fprintf(stderr, "jepsen-cluster: kv-local (TSDB_CLUSTER_WRITES, no driver) and kv, classes or lossy (the driver) "
                        "cannot share a run\n");
        return 2;
    }
    if (nemeses & N_UPGRADE) {
        if (!workload_set) {
            want_kv = 0;
            want_rep = 1;
        } else if (want_kv) {
            fprintf(stderr, "jepsen-cluster: the upgrade nemesis needs margin >= 1 (use workload kv, kv-via, classes, or meta, not kv-local)\n");
            return 2;
        }
    }
    if (want_ec_k) {
        if (!workload_set) {
            want_kv = 0;
            want_rep = 1;
        }
        rep_n = want_ec_m + 1;
        ec_detect();
        if (!strcmp(mutant, "ec-diverged")) /* the plant of the server: a replica turns DIVERGED (cluster_ec.h ec_plant) */
            setenv("TSDB_REPLD_TEST", "plantdiverge", 1);
        if (!want_rep || want_kv) {
            fprintf(stderr, "jepsen-cluster: --ec needs the workload kv, kv-via or classes (and not kv-local)\n");
            return 2;
        }
        if (nn < want_ec_k + want_ec_m + 1) {
            fprintf(stderr, "jepsen-cluster: --ec %d+%d needs --nodes of at least %d\n", want_ec_k, want_ec_m,
                    want_ec_k + want_ec_m + 1);
            return 2;
        }
        if ((nemeses & N_EC_ROT) && !ec_settles) {
            fprintf(stderr, "jepsen-cluster: the rot/rotparity/rotcold/rotthenm nemeses need a tsdbd built with TSDB_EC: there is no chunk to flip a byte in\n");
            return 2;
        }
        if ((nemeses & N_EC_ROT) && (nemeses & N_DISKLOSS)) {
            fprintf(stderr, "jepsen-cluster: --nemesis rot/rotparity/rotcold/rotthenm and diskloss cannot be combined (each uses up to m fault positions)\n");
            return 2;
        }
        if ((!!(nemeses & N_ROT) + !!(nemeses & N_ROTPARITY) + !!(nemeses & N_ROTCOLD) + !!(nemeses & N_ROTTHENM)) > 1) {
            fprintf(stderr, "jepsen-cluster: --nemesis rot, rotparity, rotcold and rotthenm cannot be combined (each uses its own fault budget up to m positions)\n");
            return 2;
        }
    } else if ((nemeses & N_EC) && !(r13_disks_on && (nemeses & N_EC) == N_DISKLOSS)) {
        fprintf(stderr, "jepsen-cluster: the partial, diskloss (without --disks), rot, rotparity, rotcold, rotthenm, mfail, m1 and stripeset nemeses need --ec K+M (or --geometry 4+2|8+2|8+4|16+4)\n");
        return 2;
    }
    if ((nemeses & N_R13) && !r13_disks_on) {
        fprintf(stderr, "jepsen-cluster: the R13 nemeses (hddeio, nvmestuck, diskback, nvmefill) need --disks nvme,nvme,hdd,hdd\n");
        return 2;
    }
    if ((nemeses & N_R13) && !want_rep) {
        fprintf(stderr, "jepsen-cluster: the R13 nemeses (hddeio, nvmestuck, diskback, nvmefill) work on kvr: they need the workload kv, kv-via or classes\n");
        return 2;
    }
    if ((nemeses & N_R9) && !want_rep) {
        fprintf(stderr, "jepsen-cluster: the R9 nemeses (out, back, two, mfail, m1, slowloss, hold, stripeset, full) work on kvr: they need the workload kv, kv-via or classes\n");
        return 2;
    }
    if ((nemeses & N_ROTYOUNG) && !want_rep) {
        fprintf(stderr, "jepsen-cluster: the rotyoung nemesis works on kvr: it needs the workload kv, kv-via or classes\n");
        return 2;
    }
    if (want_users && nn > 12) {
        fprintf(stderr, "jepsen-cluster: workload users supports at most 12 nodes (jm_clean_set is O(n^2 2^n)); got %d\n", nn);
        return 2;
    }
    if ((nemeses & N_FWDSTALL) && !want_via) {
        fprintf(stderr, "jepsen-cluster: the fwdstall nemesis needs the workload kv-via\n");
        return 2;
    }
    if ((nemeses & N_RDMA_QPERR) && opt_peer_rdma && !strcmp(opt_peer_rdma, "off")) {
        fprintf(stderr, "jepsen-cluster: the rdma-qperr nemesis cannot run with --peer-rdma off\n");
        return 2;
    }
    if ((nemeses & N_RDMA_QPERR) && !want_rep) {
        fprintf(stderr, "jepsen-cluster: the rdma-qperr nemesis needs a replicated workload (kv, kv-via or classes)\n");
        return 2;
    }
    for (int k = 0; k < NR4NEM; k++) {
        if (!(nemeses & r4nem[k].bit))
            continue;
        if (!r4nem[k].built && !getenv("JEPSEN_R4_TRY")) {
            fprintf(stderr, "jepsen-cluster: the %s nemesis needs %s, which is not on main yet (r4nem[].built in "
                            "tests/jepsen/jepsen_cluster.c; JEPSEN_R4_TRY=1 runs it anyway)\n", r4nem[k].name, r4nem[k].needs);
            return 2;
        }
        if ((r4nem[k].bit & N_R4_KV) && !want_rep) {
            fprintf(stderr, "jepsen-cluster: the %s nemesis works on kvr: it needs the workload kv, kv-via or classes\n",
                    r4nem[k].name);
            return 2;
        }
    }
    if ((nemeses & (N_SLOW | N_SLOWLOSS | N_HDDEIO | N_NVMESTUCK | N_DISKBACK)) && !outagefs_so) {
        fprintf(stderr, "jepsen-cluster: the slow, slowloss, hddeio, nvmestuck and diskback nemeses need --outagefs build/liboutagefs.so\n");
        return 2;
    }
    if (!clockjump_so) {
        const char *env_cj = getenv("CLOCKJUMP_LIB");
        if (env_cj && *env_cj) {
            clockjump_so = env_cj;
        } else if ((nemeses & N_CLOCKJUMP) || soak_on) {
            const char *sl = argv[0] ? strrchr(argv[0], '/') : NULL;
            if (sl)
                snprintf(clockjump_auto_buf, sizeof clockjump_auto_buf, "%.*s/libclockjump.so", (int)(sl - argv[0]), argv[0]);
            else
                snprintf(clockjump_auto_buf, sizeof clockjump_auto_buf, "./build/libclockjump.so");
            if (access(clockjump_auto_buf, R_OK) == 0)
                clockjump_so = clockjump_auto_buf;
        }
    }
    if ((nemeses & N_CLOCKJUMP) && (!clockjump_so || access(clockjump_so, R_OK) != 0)) {
        fprintf(stderr, "jepsen-cluster: the clockjump nemesis needs --clockjump build/libclockjump.so\n");
        return 2;
    }
    if (opt_retain_s == 0 || opt_retain_s > 100000) {
        fprintf(stderr, "jepsen-cluster: --retain-s is 1 to 100000\n");
        return 2;
    }
    /* the soak draws power and slow faults from the release set (soak_pick_fault_idx) when the shims are given, so the
     * servers must run under them from the start: a power fault on a server without crashfs kills it with SIGUSR2 */
    use_crashfs = (nemeses & N_POWER) != 0 || (soak_on && crashfs_so != NULL);
    use_outagefs = (nemeses & (N_SLOW | N_SLOWLOSS | N_HDDEIO | N_NVMESTUCK | N_DISKBACK)) != 0 ||
                   (r13_disks_on && outagefs_so != NULL) || (soak_on && outagefs_so != NULL);
    use_clockjump = (nemeses & N_CLOCKJUMP) != 0 || (soak_on && clockjump_so != NULL && access(clockjump_so, R_OK) == 0);
    soak_thp_off = soak_on && thp_is_always();
    r4_dynamic = (nemeses & (N_CHURN | N_OUT | N_BACK | N_TWO | N_SLOWLOSS | N_M1 | N_R13)) != 0 || r13_disks_on ||
                 r10_convert_on || soak_on;
    /* repl_retain_s: --retain-s; longdown 3 s (a replica down for longer needs a snapshot); a classes run until r4-replay
     * is on main the age that lets the class switches' deferral pass (CLASSES_RETAIN_S); else the cluster's default */
    retain_eff = opt_retain_s > 0 ? opt_retain_s : (nemeses & N_LONGDOWN) ? 3 : (want_classes && !R4_REPLAY_ON_MAIN) ? CLASSES_RETAIN_S : 0;
    cls_defer_s = want_classes && !R4_REPLAY_ON_MAIN ? (retain_eff > 0 ? retain_eff : 1800) : 0;
    for (int k = 0; k < (int)(sizeof r4cp / sizeof r4cp[0]) && ncps < 16; k++)
        for (int j = 0; j < CRASH_POINT_COUNT; j++)
            if (!strcmp(r4cp[k].name, crash_point_names[j]))
                cps[ncps++] = (typeof(cps[0])){r4cp[k].name, 1, 90000, 3, r4cp[k].kind};
    if (want_ec_k && ec_settles) { /* the settle's crash points: the leader's marker, a replica's apply (leader 3) */
        static const struct {
            const char *name;
            int leader;
        } ecp[] = {{"cold-after-marker", 1}, {"cold-before-apply", 3}, {"cold-mid-intent", 3}};
        for (int k = 0; k < 3; k++)
            for (int j = 0; j < CRASH_POINT_COUNT; j++)
                if (!strcmp(ecp[k].name, crash_point_names[j]))
                    cps[ncps++] = (typeof(cps[0])){ecp[k].name, 1, 45000, ecp[k].leader, 0};
    }
    rng_state = mix(seed * 0x2545f4914f6cdd1dULL + 7);

    mkdir(opt_dir, 0755);
    if (!self_checker && !self_replicas && check_limits(nn, opt_dir) != 0)
        return 2;
    snprintf(rundir, sizeof rundir, "%s/run.XXXXXX", opt_dir);
    if (!mkdtemp(rundir)) {
        fprintf(stderr, "jepsen-cluster: mkdtemp %s: %s\n", rundir, strerror(errno));
        return 2;
    }
    if (self_checker) {
        int rc = selftest_checker();
        rmtree(rundir);
        return rc;
    }
    if (self_replicas) {
        int rc = selftest_replicas();
        rmtree(rundir);
        return rc;
    }
    upg_resolve_bins();
    snprintf(secret_path, sizeof secret_path, "%s/cluster.secret", rundir);
    char err[256];
    if (cluster_make_secret(secret_path, err, sizeof err) != 0 ||
        cluster_read_secret(secret_path, secret, sizeof secret, &secret_len, err, sizeof err) != 0)
        die(2, "the cluster secret: %s", err);
    obs = calloc(MAXOBS, sizeof *obs);

    if (r13_disks_on) {
        if (opt_hdd_dir && *opt_hdd_dir) {
            mkdir(opt_hdd_dir, 0755);
            snprintf(hdd_rundir, sizeof hdd_rundir, "%s/hdd.XXXXXX", opt_hdd_dir);
            if (!mkdtemp(hdd_rundir)) {
                fprintf(stderr, "jepsen-cluster: mkdtemp %s: %s\n", hdd_rundir, strerror(errno));
                return 2;
            }
        } else {
            snprintf(hdd_rundir, sizeof hdd_rundir, "%s/hdd", rundir);
            if (mkdir(hdd_rundir, 0755) != 0 && errno != EEXIST)
                die(2, "r13: mkdir %s: %s", hdd_rundir, strerror(errno));
        }
    }
    for (int i = 0; i < MAXN; i++)
        nodes[i].sfill_pause_override = -1;
    for (int i = 0; i < nn; i++) {
        snprintf(nodes[i].dir, sizeof nodes[i].dir, "%s/n%d", rundir, i);
        snprintf(nodes[i].log, sizeof nodes[i].log, "%s/n%d.log", rundir, i);
        snprintf(nodes[i].octl, sizeof nodes[i].octl, "%s/n%d.octl", rundir, i);
        if (use_outagefs && strlen(nodes[i].octl) >= sizeof((struct sockaddr_un){0}.sun_path))
            die(2, "the outagefs control socket path %s is too long for a unix socket (use a shorter --dir)", nodes[i].octl);
        char st[PATH_MAX + 16];
        snprintf(st, sizeof st, "%s/state", nodes[i].dir);
        if (r13_disks_on) {
            r13_init_node_disks(i);
        } else if (soak_on) {
            soak_init_node_disks(i);
        } else {
            /* R13 (E58): initialise the node's --dir as an ssd disk before creating state/ inside it. */
            const char *cli = getenv("TSDB_CLI") ? getenv("TSDB_CLI") : "./build/tsdb";
            char spec[PATH_MAX + 8];
            snprintf(spec, sizeof spec, "%s:ssd", nodes[i].dir);
            pid_t p = fork();
            if (p < 0)
                die(2, "fork: %s", strerror(errno));
            if (p == 0) {
                execl(cli, "tsdb", "disk", "init", spec, (char *)NULL);
                _exit(127);
            }
            int wst = 0;
            waitpid(p, &wst, 0);
            if (!WIFEXITED(wst) || WEXITSTATUS(wst) != 0)
                die(2, "tsdb disk init %s failed (status 0x%x; TSDB_CLI=%s)", spec, wst, cli);
        }
        if (mkdir(st, 0755) != 0)
            die(2, "mkdir %s: %s", st, strerror(errno));
        if ((nemeses & N_FULL) || soak_on)
            r9_fillpct_set(i, 50);
        proxy_start(i);
    }
    trace_on = getenv("JEPSEN_TRACE") && atoi(getenv("JEPSEN_TRACE")) > 0;
    if (want_rep && (nemeses & N_MIDCOMMIT) && strcmp(mutant, "unfired")) {
        int cand[NCPS], nc = 0;
        for (int k = 0; k < NCPS; k++)
            if (cps[k].placed && cps[k].leader && r4_cp_ok(k) && (want_classes || strcmp(cps[k].name, "class-switch")))
                cand[nc++] = k;
        term_cp = cand[rnd() % (uint64_t)nc];
        const char *want_cp = getenv("JEPSEN_TERMINAL"); /* a point by name, to try one (the run's seed picks otherwise) */
        for (int k = 0; want_cp && *want_cp && k < nc; k++)
            if (!strcmp(cps[cand[k]].name, want_cp))
                term_cp = cand[k];
        snprintf(term_trigger, sizeof term_trigger, "%s/terminal.trigger", rundir);
        snprintf(term_spec, sizeof term_spec, "%s:1@%s", cps[term_cp].name, term_trigger);
    }
    cj_init_nodes();
    start_nodes_par(term_cp >= 0 ? term_spec : NULL);
    cluster_form();
    settle("the formation");
    bk_record_src_uuid();
    if (soak_on) {
        int sr = run_soak();
        cj_cleanup_nodes();
        return sr;
    }
    if (want_ec_k || r10_need_ec)
        ec_form_stores();
    else {
        if (r13_disks_on)
            r13_wait_all_disks_registered(30000);
        if ((nemeses & (N_R9 | N_R13)) || opt_geometry[0] || r13_disks_on || r10_convert_on)
            ec_poller_start();
    }
    if (want_kv)
        kv_setup();
    if (want_rep) {
        rep_setup();
        r13_nvmefill_setup();
    }
    if (want_lossy)
        cl_setup();
    if (rdma_tracking()) {
        struct rdma_mstat rms;
        rdma_sample_all(&rms);
    }
    atomic_store(&sampler_run, 1);
    pthread_create(&sampler_th, NULL, sampler, NULL);
    if (want_kv || want_rep)
        kv_start();
    if (want_users)
        ju_start();
    if (want_lossy)
        cl_start();
    printf("jepsen-cluster: %d nodes, seed %" PRIu64 ", %d s, nemeses %" PRIu64 ", workloads%s%s%s%s%s, run in %s%s%s\n", nn, seed,
           seconds, nemeses, want_meta ? " meta" : "", want_kv ? " kv-local" : "",
           want_classes ? " classes" : want_via ? " kv-via" : want_rep ? " kv" : "", want_users ? " users" : "",
           want_lossy ? " lossy" : "", rundir, term_cp >= 0 ? "; terminal crash point " : "",
           term_cp >= 0 ? cps[term_cp].name : "");
    fflush(stdout);

    uint64_t kinds[NNEM];
    int nk = 0;
    for (int b = 0; b < NNEM; b++)
        if (nemeses & (1ULL << b))
            kinds[nk++] = 1ULL << b;
    int64_t t_start = now_ms(), t_end = t_start + (int64_t)seconds * 1000;
    upg_t_start_ms = t_start;
    int takeover = !strncmp(mutant, "takeover", 8);
    unsigned rounds = 0, applied = 0;
    while (now_ms() < t_end) { /* --nemesis none: the workloads run their seconds without faults */
        check_unexpected_exits();
        if (r10_convert_on) {
            r10_maybe_start_conv(t_start);
            r10_poll_conv();
        }
        if (takeover && !takeover_done && now_ms() - t_start > (int64_t)seconds * 1000 / 3) {
            takeover_event();
            settle("the takeover");
        }
        if (!nk) {
            hold_ms(500);
            continue;
        }
        uint64_t kind = kinds[rnd() % (uint64_t)nk];
        if (kind == N_UPGRADE && atomic_load(&upg_completed)) {
            if (nk > 1) {
                while (kind == N_UPGRADE)
                    kind = kinds[rnd() % (uint64_t)nk];
            } else if (t_end - now_ms() > 15000LL) {
                /* Post-finish soak for remaining run time: inject faults and verify rules bit 0 stays active. */
                rounds++;
                applied++;
                effect_seen = 0;
                uint64_t post_kind = (rnd() % 3 == 0) ? N_KILL : (rnd() % 2 == 0) ? N_PARTITION : N_PAUSE;
                const struct nem_entry *pne = nem_dispatch_by_bit(post_kind);
                faults[pne->fault_idx]++;
                pne->fn();
                if (!effect_seen)
                    die(1, "the %s post-upgrade fault (round %u) had no effect", pne->name, rounds);
                settle(pne->settle_msg);
                upg_wait_rules_all(1, 15000);
                hold_ms(rnd_range(300, 1200));
                continue;
            } else {
                hold_ms(500);
                continue;
            }
        }
        rounds++;
        if (!strcmp(mutant, "idle")) { /* the planted nemesis that sleeps through its naps */
            hold_ms(rnd_range(2000, 4000));
            continue;
        }
        applied++;
        effect_seen = 0;
        if (term_cp >= 0 && !term_done && now_ms() - t_start >= (int64_t)seconds * 600) {
            faults[3]++;
            nem_terminal();
            settle("the terminal crash point");
            hold_ms(rnd_range(300, 1200));
            continue;
        }
        const struct nem_entry *ne = nem_dispatch_by_bit(kind);
        if (!ne)
            die(2, "no dispatch entry for nemesis bit 0x%" PRIx64, kind);
        faults[ne->fault_idx]++;
        ne->fn();
        if (rdma_tracking()) {
            struct rdma_mstat rms;
            rdma_sample_all(&rms);
        }
        if (!effect_seen)
            die(1, "the %s nemesis (round %u) had no effect: nothing was killed, stopped, cut, delayed or crashed",
                ne->name, rounds);
        settle(ne->settle_msg);
        hold_ms(rnd_range(300, 1200));
    }
    if (term_cp >= 0 && !term_done) {
        cp_unfired++;
        snprintf(unfired_msg, sizeof unfired_msg, "the terminal crash point %s was never triggered (the run was too short)",
                 cps[term_cp].name);
    }
    /* the end: everything healed, resumed and running (skipping nodes killed permanently by out/m1) */
    r9_sfill_pause_clear_all();
    net_heal();
    for (int i = 0; i < nn; i++) {
        if (nodes[i].dead_for_good)
            continue;
        pid_t pid;
        node_snap(i, &pid, NULL, NULL);
        if (pid > 0 && nodes[i].paused)
            pause_node(i, 0);
        else if (pid <= 0)
            restart_node(i);
    }
    settle("the last heal");
    if (r10_convert_on)
        r10_await_conv_end();
    if (want_users) { /* the probes go on a while after the admin ops stop: every member is clean and must agree */
        ju_stop_admin();
        hold_ms(3000);
        ju_stop();
    }
    /* classes_tail: under kill and power the writer changed too often for its switches to come out of CLS_DEFER, so a
     * run that has made none yet goes on without faults (the writers still running) until one is in a CLASSES; the
     * check at the end fails a run of 30 s or more that has none even then */
    if (want_classes && seconds >= 30 && classes_most() < 2 * 24 &&
        !(term_fired && !strcmp(cps[term_cp].name, "class-switch"))) {
        int64_t t0 = now_ms();
        while (classes_most() < 2 * 24 && now_ms() - t0 < CLASSES_TAIL_MS) {
            check_unexpected_exits();
            usleep(200000);
        }
        printf("jepsen-cluster: classes: %s %lld ms into the quiet tail after the last heal\n",
               classes_most() < 2 * 24 ? "still no switch" : "the first switch", (long long)(now_ms() - t0));
    }
    int viol = 0;
    uint64_t indet_applied = 0, nreads = 0, nwrites = 0;
    if (want_kv || want_rep) {
        kv_stop();
        if (want_rep)
            hold_ms(2000); /* the leader's commit point passes what was appended for the writes that timed out */
        if (want_rep) {
            /* a replica that left the ISR (out for isr_lag_ms under a kill, pause, partition or power loss) holds
             * what was acknowledged without it only once it has caught up and joined again; the end compares every
             * replica with the leader's final read, so it waits for that. One that never joins is a finding. */
            int64_t t0 = now_ms();
            uint64_t ver;
            int full = rep_full_mask();
            int m = rep_isr_mask(&ver);
            for (; m != full && now_ms() - t0 < 90000; m = rep_isr_mask(&ver))
                usleep(200000);
            if (m != full) {
                fprintf(stderr, "jepsen-cluster: FAIL: the ISR of kvr is not whole 90 s after the last heal (mask %d, "
                        "want %d, version %" PRIu64 "): a replica never caught up and joined again\n", m, full, ver);
                isr_short = 1;
            } else if (now_ms() - t0 > 200) {
                printf("jepsen-cluster: kvr's ISR whole again %lld ms after the writers stopped\n",
                       (long long)(now_ms() - t0));
                hold_ms(2000);
            }
        }
        if (want_rep) {
            r4_end_bad += rep_final_check();
            r4_end_bad += r4_leftovers_check();
            if (nemeses & N_CHURN)
                r4_end_bad += r4_move_trace_check();
        }
        for (int i = 0; i < nhists; i++)
            kv_final(i);
        if (want_ec_k || r10_convert_on)
            r4_end_bad += ec_members_check();
        if (!strcmp(mutant, "lost-write")) { /* planted: the final state of node 0 lacks a write that was acknowledged */
            struct hist *h = &hists[0];
            for (int k = 0; k < KEYS; k++) {
                uint32_t v = h->final[k];
                if (v && v <= h->nw && h->w[v - 1].st == WS_OK) {
                    h->final[k] = 0;
                    break;
                }
            }
        }
        for (int i = 0; i < nhists; i++) {
            viol += check_hist(&hists[i], &indet_applied);
            nwrites += hists[i].nw;
            nreads += hists[i].nr[0];
        }
    }
    if (want_lossy)
        r4_end_bad += cl_stop_and_check();
    atomic_store(&sampler_run, 0);
    pthread_join(sampler_th, NULL);
    proc_metrics_sample();
    unsigned terms, changes;
    int split = want_meta ? check_election_safety(&terms, &changes) : 0;
    if (!want_meta)
        terms = changes = 0;
    const char *dirs[MAXN * 3];
    int nd = replica_dirs(dirs, MAXN * 3);
    int rdiff = isr_short, isr = rep_full_mask();
    if (want_ec_k || r10_convert_on || (nemeses & (N_R9 | N_R13)) || opt_geometry[0] || r13_disks_on)
        r4_end_bad += ec_div_check(); /* its own FAIL line: not one of "the replicas differ" */
    if (nemeses & N_R12)
        r4_end_bad += r12_end_check();
    if (want_ec_k || r10_convert_on || (nemeses & N_R9) || opt_geometry[0])
        r4_end_bad += r9_end_check();
    if (r13_disks_on || (nemeses & N_R13))
        r4_end_bad += r13_end_check();
    if (r10_convert_on)
        r4_end_bad += r10_end_check();
    struct rdma_mstat rdma_end;
    memset(&rdma_end, 0, sizeof rdma_end);
    if (rdma_tracking())
        rdma_sample_all(&rdma_end);
    /* a clean stop of every node: SIGTERM, status 0 (parallel) */
    int unclean = stop_nodes_par();
    if (rdma_tracking())
        rdma_pool_leaks = rdma_check_logs_for_leaks();
    if (foreign_pid > 0) {
        signal_child(foreign_pid, SIGTERM);
        waitpid(foreign_pid, NULL, 0);
    }
    /* Non-EC volumes: read every replica directory in place read-only (cvol_check). EC volumes have META
     * requires=tier and settled .ec parts backed by the chunk stores, so ec_members_check above already verified every
     * replica live through leadership transfers (full series equality, final keys, and fill_check). */
    if (nd > 0 && !want_ec_k && !r10_convert_on) {
        rdiff += replicas_equal(dirs, nd, 1);
        rdiff += rep_check(0, isr, &viol);
        if (rdiff)
            fprintf(stderr, "jepsen-cluster: FAIL: %d difference(s) between the replicas of kvr, with its leader's "
                            "final read, or in the filler's large writes\n", rdiff);
    }
    if (r10_convert_on && nd > 0)
        rdiff += r10_post_stop_check(dirs, nd);
    else if (want_ec_k && nd > 0)
        rdiff += ec_parts_check(dirs, nd);
    if (want_lossy)
        rdiff += cl_replicas_equal();
    int bk_rc = bk_end_check();
    if (bk_rc == 1)
        r4_end_bad++;
    atomic_store(&stopping, 1);

    unsigned total_faults = 0;
    for (int k = 0; k < NNEM; k++)
        total_faults += faults[k];
    printf("faults applied: kill %u, partition %u (cuts applied %d%s), pause %u, midcommit %u (crash points hit %u, %u of them while serving, "
           "never fired %u), power %u (losses %u, idle %u), fwdstall %u (%u writes held, %u misses), rdma-qperr %u, "
           "rotparity %u, rotcold %u, rotyoung %u, rotthenm %u; restarts %u, rounds %u\n",
           faults[0], faults[1], partitions_applied, partitions_planted_noop ? ", PLANTED NO-OP" : "", faults[2],
           faults[3], cp_hits, cp_hits_serving, cp_unfired, faults[4], power_hits, power_idle, faults[5], fwd_stalls_held, fwd_stall_misses,
           faults[14], faults[15], faults[16], faults[17], faults[18], restarts, rounds);
    if (nemeses & (N_KILL2 | N_SLOW | N_R4_KV))
        printf("r4: kill2 %u rounds (%u took two of kvr's replicas), slow %u, longdown %u (%u of them with a snapshot installed), "
               "rebuild %u (%u rebuilt, %u by a snapshot, %u void), churn %u (%u moves, %u transfers accepted of which %u landed, %u cancels, %u refused)\n",
               kill2_done, kill2_rep, slow_done, longdown_done, longdown_snaps, rebuild_done,
               rebuild_ok, rebuild_snaps, rebuild_void, faults[10], churn_moves, churn_transfers, churn_landed, churn_cancels, churn_refused);
    if (use_crashfs)
        printf("crashfs: %" PRIu64 " node starts, %" PRIu64 " of them with CRASHFS_TEAR, the rest CRASHFS_REWRITE=old\n",
               (uint64_t)atomic_load(&crashfs_starts), (uint64_t)atomic_load(&crashfs_tears));
    printf("settles: %d (mean %lld ms, max %lld ms); proxy: %" PRIu64 " links held, %" PRIu64 " reset by a heal\n", settles,
           settles ? (long long)(settle_ms_total / settles) : 0, (long long)settle_ms_max, (uint64_t)atomic_load(&held_links),
           (uint64_t)atomic_load(&reset_links));
    if (want_meta)
        printf("meta: %" PRIu64 " STATUS samples (%" PRIu64 " unanswered), %u terms with a leader, %u leader changes seen\n",
               samples_ok, samples_failed, terms, changes);
    if (want_rep) {
        struct stat cs;
        char cl[PATH_MAX + 48];
        snprintf(cl, sizeof cl, "%s/CLASSES", rep_dir[0]);
        printf("%s: filler inserts %" PRIu64 " acknowledged, %" PRIu64 " not; CLASSES %lld bytes on node %d; terminal "
               "crash point %s%s\n", want_classes ? "classes" : want_via ? "kv-via" : "kv", (uint64_t)atomic_load(&fill_ok),
               (uint64_t)atomic_load(&fill_err), stat(cl, &cs) == 0 ? (long long)cs.st_size : -1LL, rep_nodes[0],
               term_cp >= 0 ? cps[term_cp].name : "none", term_cp < 0 ? "" : term_fired ? " (fired)" : " (did not fire)");
    }
    if (want_kv || want_rep)
        printf("%s: %" PRIu64 " writes acknowledged, %" PRIu64 " refused, %" PRIu64 " indeterminate (%" PRIu64
               " of them applied), %" PRIu64 " reads, %" PRIu64 " MOVED followed; %u connections, %u refused for a port "
               "the node does not hold\n",
               want_kv ? "kv-local" : want_via ? "kv-via" : "kv", (uint64_t)atomic_load(&kv_ok), (uint64_t)atomic_load(&kv_fail), (uint64_t)atomic_load(&kv_indet),
               indet_applied, nreads, (uint64_t)atomic_load(&kv_moved), (unsigned)atomic_load(&client_connects), (unsigned)atomic_load(&refused_foreign));
    (void)nwrites;
    ec_summary();
    r12_summary();
    r9_summary();
    r13_summary();
    r10_summary();
    upg_summary();
    bk_summary();
    cl_summary();
    if (want_via)
        printf("kv-via: %" PRIu64 " writes and %" PRIu64 " reads answered through a member that did not lead kvr, %" PRIu64
               " read-your-writes reads, %d stall window(s) checked, %" PRIu64 " of %" PRIu64 " nemesis picks aimed at an entry "
               "node\n", (uint64_t)atomic_load(&via_fwd),
               (uint64_t)atomic_load(&via_fwd_reads), (uint64_t)atomic_load(&via_ryw_reads), nstalls,
               (uint64_t)atomic_load(&via_aimed), (uint64_t)atomic_load(&via_picks));
    if (rdma_tracking())
        printf("rdma: mode %s, max rdma links %" PRIu64 " (end rdma %" PRIu64 ", tcp %" PRIu64 "), qperr_fired %u "
               "(backoff rounds %u), qp_errors %" PRIu64 ", credit_stalls %" PRIu64 ", rnr_retries %" PRIu64
               ", fallbacks(qp_error=%" PRIu64 " backoff=%" PRIu64 " pool=%" PRIu64 " other=%" PRIu64 "), pool_leaks %u\n",
               opt_peer_rdma ? opt_peer_rdma : "auto", rdma_max_up_links, rdma_end.up_rdma, rdma_end.up_tcp,
               rdma_qperr_fired, rdma_backoff_rounds, rdma_end.qp_errors, rdma_end.credit_stalls, rdma_end.rnr_retries,
               rdma_end.fb_qperr, rdma_end.fb_backoff, rdma_end.fb_pool, rdma_end.fb_other, rdma_pool_leaks);
    int rc = 0;
    if (opt_peer_rdma && !strcmp(opt_peer_rdma, "on") && rdma_max_up_links == 0) {
        fprintf(stderr, "jepsen-cluster: FAIL: --peer-rdma on saw 0 RDMA links on /metrics\n");
        rc = 1;
    }
    if ((nemeses & N_RDMA_QPERR) && rdma_qperr_fired == 0) {
        fprintf(stderr, "jepsen-cluster: FAIL: rdma-qperr nemesis fired 0 QP errors\n");
        rc = 1;
    }
    if (rdma_pool_leaks > 0) {
        fprintf(stderr, "jepsen-cluster: FAIL: %u RDMA pool leak(s) / drain timeout(s) in server logs\n", rdma_pool_leaks);
        rc = 1;
    }
    if (viol) {
        fprintf(stderr, "jepsen-cluster: FAIL: %d violation(s):", viol);
        for (int k = 0; k < V_KINDS; k++)
            fprintf(stderr, " %s %d%s", viol_name[k], viol_by[k], k + 1 < V_KINDS ? "," : "\n");
        rc = 1;
    }
    if (split) {
        fprintf(stderr, "jepsen-cluster: FAIL: %d term(s) with two leaders\n", split);
        rc = 1;
    }
    if (want_users && ju_report())
        rc = 1;
    if (cut_violations) {
        fprintf(stderr, "jepsen-cluster: FAIL: %d cut direction(s) exchanged frames while cut: the partition was not applied\n",
                cut_violations);
        rc = 1;
    }
    if (cp_unfired) {
        fprintf(stderr, "jepsen-cluster: FAIL: %s\n", unfired_msg);
        rc = 1;
    }
    if (unclean || rdiff || r4_end_bad)
        rc = 1;
    if ((nemeses & N_KILL2) && want_rep && kill2_done >= 1 && !kill2_rep) {
        fprintf(stderr, "jepsen-cluster: FAIL: %u kill2 round(s) and none took two of kvr's replicas\n", kill2_done);
        rc = 1;
    }
    /* a coverage miss, like an idle nemesis: at least half the rounds must have taken a snapshot (honest runs: 16 to 18
     * of 17 to 18, 7 of 8 in 120 s), or a retain cap that stopped working would pass on a round or two */
    if ((nemeses & N_LONGDOWN) && longdown_done >= 1 && 2 * longdown_snaps < longdown_done) {
        fprintf(stderr, "jepsen-cluster: FAIL: %u longdown round(s) (a replica down past repl_retain_s %d) and only %u "
                        "took a snapshot (the directory of its volume was replaced): the others caught up from the log, "
                        "which tests nothing of R4\n", longdown_done, retain_eff > 0 ? retain_eff : 3, longdown_snaps);
        rc = 1;
    }
    if ((nemeses & N_REBUILD) && rebuild_done >= 1 && !rebuild_ok) { /* every round void: plain kills, nothing was rebuilt */
        fprintf(stderr, "jepsen-cluster: FAIL: %u rebuild round(s) and none rebuilt a replica (%u void: the cluster moved the "
                        "replica away meanwhile)\n", rebuild_done, rebuild_void);
        rc = 1;
    }
    if ((nemeses & N_REBUILD) && rebuild_ok >= 1 && 2 * rebuild_snaps < rebuild_ok) { /* as longdown's: the rebuild is by snapshot */
        fprintf(stderr, "jepsen-cluster: FAIL: %u rebuild round(s) and only %u were filled by a snapshot (a SNAPDONE in the "
                        "rebuilt v<N>): the others were filled from the log, which tests nothing of R4's rebuild\n",
                rebuild_ok, rebuild_snaps);
        rc = 1;
    }
    if ((nemeses & N_CHURN) && churn_transfers >= 3 && !churn_landed) {
        fprintf(stderr, "jepsen-cluster: FAIL: %u planned transfers accepted and the leadership of kvr never reached the "
                        "named member\n", churn_transfers);
        rc = 1;
    }
    if ((nemeses & N_CHURN) && faults[10] >= 3 && !churn_moves && !churn_transfers) {
        fprintf(stderr, "jepsen-cluster: FAIL: %u churn rounds and no transfer or move was accepted (%u refused)\n",
                faults[10], churn_refused);
        rc = 1;
    }
    if ((want_kv || want_rep) && (!atomic_load(&kv_ok) || !nreads)) { /* nothing to check is no evidence */
        fprintf(stderr, "jepsen-cluster: FAIL: the workload did nothing: %" PRIu64 " writes acknowledged, %" PRIu64
                " reads\n", (uint64_t)atomic_load(&kv_ok), nreads);
        rc = 1;
    }
    if (want_via && (!atomic_load(&via_fwd) || !atomic_load(&via_fwd_reads) || !atomic_load(&via_ryw_reads))) {
        fprintf(stderr, "jepsen-cluster: FAIL: kv-via checked no forwarding: %" PRIu64 " writes and %" PRIu64
                " reads through a member that does not lead kvr, %" PRIu64 " read-your-writes reads\n",
                (uint64_t)atomic_load(&via_fwd), (uint64_t)atomic_load(&via_fwd_reads), (uint64_t)atomic_load(&via_ryw_reads));
        rc = 1;
    }
    /* the picks a third of which should go to an entry node (via_pick): with this many, none aimed means the aim is
     * gone ((2/3)^30 by chance, and via_pick answers -1 only while no client has a non-leader member) */
    if (want_via && atomic_load(&via_picks) >= 30 && !atomic_load(&via_aimed)) {
        fprintf(stderr, "jepsen-cluster: FAIL: kv-via: none of %" PRIu64 " nemesis picks was aimed at an entry node\n",
                (uint64_t)atomic_load(&via_picks));
        rc = 1;
    }
    /* a classes run whose series never switched checked no CLASS marker; a terminal crash point that fired inside a
     * switch counts as one (its record may never have reached CLASSES) */
    if (want_classes && seconds >= 30 && !(term_fired && !strcmp(cps[term_cp].name, "class-switch"))) {
        long long most = classes_most();
        if (most < 2 * 24) { /* 24-byte records: the filler's first class, then one per switch */
            fprintf(stderr, "jepsen-cluster: FAIL: the classes workload made no class switch, not even in %d s without "
                            "faults after the last heal (CLASSES %lld bytes at most on kvr's replicas)\n",
                    CLASSES_TAIL_MS / 1000, most);
            rc = 1;
        }
    }
    /* a round of the older nemeses is 3 to 8 s. A longdown round holds the node down repl_retain_s + 4 to 10 s and then
     * waits for the snapshot, a rebuild round for the reset and the snapshot (measured: about 17 s at the default
     * retain of 3 and about 12 s). A kill2 round holds both nodes down for 5 s to a fifth of the run (60 s at most) and
     * waits for the whole ISR (measured: 12 s in a run of 60 s), a slow one the same up to 30 s. The rounds pick a nemesis
     * at random, so the honest round is the mean of the chosen ones, and the floor, as everywhere, a third of the honest
     * rate (never below one fault). A list without these keeps its 10 s. */
    int per_round = 10;
    if (nemeses & (N_KILL2 | N_SLOW | N_LONGDOWN | N_REBUILD | N_R12 | N_R9 | N_R13 | N_BACKUP) ||
        (r13_disks_on && (nemeses & N_DISKLOSS))) {
        int sum = 0, n = 0;
        for (int k = 0; k < nk; k++) {
            sum += kinds[k] == N_LONGDOWN ? (retain_eff > 0 ? retain_eff : 3) + 14
                 : kinds[k] == N_REBUILD  ? 12
                 : kinds[k] == N_KILL2    ? (5000 + hold_hi(60000)) / 2000 + 5
                 : kinds[k] == N_SLOW     ? (5000 + hold_hi(30000)) / 2000 + 3
                 : kinds[k] == N_ROTTHENM ? 15
                 : kinds[k] == N_ROTYOUNG ? 12
                 : (kinds[k] & (N_ROTPARITY | N_ROTCOLD)) ? 8
                 : (kinds[k] & (N_OUT | N_BACK))          ? (int)S.rebuild_after_s + 25
                 : kinds[k] == N_TWO                      ? (int)S.rebuild_after_s + 15
                 : kinds[k] == N_HOLD                     ? (int)S.rebuild_after_s + 20
                 : kinds[k] == N_SLOWLOSS                 ? 25
                 : (kinds[k] & N_R9)                      ? 15
                 : kinds[k] == N_DISKBACK                 ? (opt_diskback_hold_s > 0 ? opt_diskback_hold_s + 25 : 25)
                 : (r13_disks_on && kinds[k] == N_DISKLOSS) ? (int)S.rebuild_after_s + 30
                 : (kinds[k] & N_R13)                     ? 25
                 : kinds[k] == N_BACKUP                   ? 12
                                                          : 6;
            n++;
        }
        per_round = 3 * sum / n;
    }
    unsigned expect = (unsigned)(seconds / per_round > 0 ? seconds / per_round : 1);
    if (nk && !takeover && !(nemeses & N_UPGRADE) && total_faults < expect) {
        fprintf(stderr, "jepsen-cluster: FAIL: only %u faults in %d s (at least %u expected): the nemesis was idle\n",
                total_faults, seconds, expect);
        rc = 1;
    }
    if ((nemeses & N_UPGRADE) && !atomic_load(&upg_completed)) {
        fprintf(stderr, "jepsen-cluster: FAIL: rolling upgrade nemesis did not complete\n");
        rc = 1;
    }
    if ((nemeses & N_PARTITION) && seconds >= 30 && faults[1] && !partitions_applied && !delays_applied && !partitions_planted_noop) {
        fprintf(stderr, "jepsen-cluster: FAIL: partitions were chosen and none was applied\n");
        rc = 1;
    }
    /* what the faults did, over the run (a round that does nothing is caught at its end; these are about the proxy and
     * the members: a heal that never reset a held link, a delay that never delayed a byte, a pause nobody noticed) */
    if (!takeover && partitions_applied >= 3 && !partitions_planted_noop && (!atomic_load(&held_links) || !atomic_load(&reset_links))) {
        fprintf(stderr, "jepsen-cluster: FAIL: %d cuts applied, %" PRIu64 " links held and %" PRIu64 " reset by a heal: "
                "a held link must be reset at the heal\n", partitions_applied, (uint64_t)atomic_load(&held_links),
                (uint64_t)atomic_load(&reset_links));
        rc = 1;
    }
    if (delays_applied >= 3 && !atomic_load(&delayed_bytes)) {
        fprintf(stderr, "jepsen-cluster: FAIL: %u delays applied and not one byte was delayed\n", delays_applied);
        rc = 1;
    }
    if (pauses_done >= 3 && !pauses_seen) {
        fprintf(stderr, "jepsen-cluster: FAIL: %u pauses and no live node ever saw the paused member silent\n", pauses_done);
        rc = 1;
    }
    if (want_meta && leader_cuts >= 4 && !leader_replaced) {
        fprintf(stderr, "jepsen-cluster: FAIL: the leader was cut from every node %u times and was never replaced\n",
                leader_cuts);
        rc = 1;
    }
    printf("effects: %u pauses seen silent by a live node of %u, %u leader cuts (%u with a new leader), %u delays "
           "(%" PRIu64 " bytes delayed)\n", pauses_seen, pauses_done, leader_cuts, leader_replaced, delays_applied,
           (uint64_t)atomic_load(&delayed_bytes));
    {
        uint64_t rss_max = 0, rss_sum = 0;
        unsigned fd_max = 0, fd_sum = 0;
        for (int i = 0; i < nn; i++) {
            uint64_t r = atomic_load(&nodes[i].peak_rss_kb);
            unsigned f = atomic_load(&nodes[i].peak_fds);
            if (r > rss_max)
                rss_max = r;
            rss_sum += r;
            if (f > fd_max)
                fd_max = f;
            fd_sum += f;
        }
        printf("resources: wall %.1f s; peak RSS per node: max %.1f MiB, mean %.1f MiB (sum %.1f MiB); "
               "peak FDs per node: max %u, mean %.1f (harness %u)\n",
               (double)(now_ms() - wall_t0) / 1000.0, (double)rss_max / 1024.0,
               nn ? (double)rss_sum / (1024.0 * nn) : 0.0, (double)rss_sum / 1024.0, fd_max,
               nn ? (double)fd_sum / nn : 0.0, (unsigned)atomic_load(&harness_peak_fds));
    }
    if (th_conntrack_drops() > ct_drops0)
        printf("machine: the kernel's connection tracking dropped %llu packets during the run (a full table, "
               "nf_conntrack_max): connections on localhost went unanswered; run fewer jobs at once here\n",
               th_conntrack_drops() - ct_drops0);
    if (cj_end_check())
        rc = 1;
    if (atomic_load(&unmapped_links)) {
        fprintf(stderr, "jepsen-cluster: FAIL: %" PRIu64 " proxied link(s) came from a member id that the node table lacks: "
                "they were neither cut nor counted\n", (uint64_t)atomic_load(&unmapped_links));
        rc = 1;
    }
    if (!rc && (r12_harness_err || bk_rc == 2 || bk_harness_err))
        rc = 2;
    if (!rc && bk_inconclusive)
        rc = 3; /* a liveness bound of a restored cluster ran out: says nothing about tsdb (the rerun takes the next seed) */
    printf("jepsen-cluster: %s (seed %" PRIu64 ")\n",
           rc == 2 ? "HARNESS ERROR" : rc == 3 ? "INCONCLUSIVE" : rc ? "FAILED" : "ok", seed);
    cj_cleanup_nodes();
    if (!rc && !getenv("JEPSEN_KEEP")) {
        rmtree(rundir);
        if (opt_hdd_dir && hdd_rundir[0])
            rmtree(hdd_rundir);
    } else if (rc)
        fprintf(stderr, "  logs and state of the nodes kept in %s\n", rundir);
    (void)keep_run;
    return rc;
}
