/* SPDX-License-Identifier: Apache-2.0 */
/*
 * Client for tsdbd. Mirrors the embedded API in tsdb.h; one tsdbc is one TCP
 * connection and must be used by one thread at a time (open one per thread).
 *
 *   tsdbc *c;
 *   tsdbc_connect_auth("127.0.0.1", 7070, user, password, &c);  (a user with read and insert on the series)
 *   tsdb_sid id;
 *   tsdbc_series(c, "pump7.flow", 1, &id);
 *   tsdbc_insert_series(c, id, ts, values, n);
 *   tsdbc_query_agg(c, id, start, end, 60000, &buckets, &nb);
 *   tsdbc_close(c);
 *
 * Inserts can be pipelined: tsdbc_insert_async sends without waiting for the
 * acknowledgement, tsdbc_wait collects them (and returns the first error).
 * The server applies requests of one connection in order.
 */
#ifndef TSDB_CLIENT_H
#define TSDB_CLIENT_H

#include "tsdb.h"
#include "tsdb_filter.h"
#include "tsdb_wire.h"

#ifdef __cplusplus
extern "C" {
#endif

typedef struct tsdbc tsdbc;

/* Connects, giving up on each address after TSDBC_CONNECT_TIMEOUT_MS (10 s, as
 * the Rust, Python and Java clients do). TCP keepalive is on: the first probe
 * after 30 s of silence, then every 10 s, and the connection is dropped after 3
 * unanswered probes, so a server that vanished without a reset is noticed
 * about a minute later instead of never. Requests wait without a time limit
 * unless tsdbc_set_timeout says otherwise. */
#define TSDBC_CONNECT_TIMEOUT_MS 10000
#define TSDBC_KEEPALIVE_IDLE_S 30
#define TSDBC_KEEPALIVE_INTERVAL_S 10
#define TSDBC_KEEPALIVE_COUNT 3
/* Connecting asks the server's protocol version (HELLO): a server below 12 (TSDB_PROTOCOL_MIN) is refused with
 * TSDB_ERR_INVALID and a line on stderr. Without a user it works only with a tsdbd started with --no-auth; one that
 * requires a login answers TSDB_ERR_AUTH (tsdbc_connect_auth, tsdbc_connect_opts). */
int tsdbc_connect(const char *host, int port, tsdbc **out);
/* The same with its own connect timeout; 0 waits as long as the kernel does. */
int tsdbc_connect_timeout(const char *host, int port, int connect_ms, tsdbc **out);

/* Login (SCRAM-SHA-256, docs/design-auth.md). The client checks the server's signature, so a server that does not
 * hold the user's verifier fails the connect too. PBKDF2 runs once per (user, password, salt, iterations) per
 * process: the keys it gives are cached, and later connects cost four HMACs. Any failure (unknown user, wrong
 * password, a server that cannot prove itself) is TSDB_ERR_AUTH.
 *
 * A password is 1 to TSDBC_PASSWORD_MAX bytes, in every client and the CLI; a password file holds it in its first
 * line, without the "\n" or "\r\n" that ends it. An empty or longer password, or a password file that cannot be read
 * or holds none, is TSDB_ERR_INVALID (a file's path and the reason go to stderr), never retried as a network error;
 * so is a user with neither password nor password_file. */
#define TSDBC_PASSWORD_MAX 1023
enum { TSDBC_RDMA_OFF = 0, TSDBC_RDMA_AUTO = 1, TSDBC_RDMA_ON = 2 };
enum { TSDBC_TLS_MIN_1_2 = 0, TSDBC_TLS_MIN_1_3 = 1 };

typedef struct tsdbc_options {
    const char *user;          /* NULL: no login (a tsdbd with --no-auth) */
    const char *password;      /* the password's bytes (UTF-8, no normalization), or */
    const char *password_file; /* the first line of this file */
    int connect_ms;            /* 0: TSDBC_CONNECT_TIMEOUT_MS; below 0 waits as long as the kernel does. With rdma =
                                  TSDBC_RDMA_AUTO each of the two dials of a fallback (below) gets it: up to twice as long */
    int require_auth;          /* refuse (TSDB_ERR_AUTH) a server that does not ask for a login */
    int rdma;                  /* TSDBC_RDMA_OFF (default), _AUTO (upgrade if advertised), _ON (require RDMA).
                                  AUTO: when the server accepts the upgrade but the queue pair does not connect, the
                                  client dials again over TCP and, for the next 5 minutes, no AUTO connection of the
                                  process to ANY node tries RDMA (one timer for the process, not one per node); ON fails.
                                  Over RDMA the receive slots (16, or 12/8/4 with a smaller memlock) hold the replies the
                                  application has not read, and a pipeline that sends or waits (tsdbc_insert_async,
                                  tsdbc_wait) keeps taking them off the slots. tsdbd does not count up to 256 KiB of
                                  unread replies against --send-timeout, as a TCP socket buffer would absorb them; a
                                  larger backlog left unread for that long gets the connection closed, as over TCP. */
    const char *rdma_dev;      /* NULL: first active InfiniBand port; else "DEV" or "DEV:PORT" */
    int rdma_poll_us;          /* busy-poll CQ duration in us before blocking (0: default 25 us; < 0: disable;
                                  overridden by TSDBC_RDMA_POLL_US env var, clamped to 0..1000 us) */
    int tls;                   /* nonzero: wrap the connection in TLS (disables RDMA; use SCRAM-SHA-256-PLUS when offered) */
    const char *tls_ca;        /* NULL: system default CA store; else PEM CA bundle path */
    const char *tls_cert;      /* client certificate chain PEM path for mTLS (requires tls_key) */
    const char *tls_key;       /* client private key PEM path for mTLS (requires tls_cert) */
    const char *tls_sni;       /* NULL: verify and send SNI for the connect host; else override hostname/IP */
    int tls_min_version;       /* TSDBC_TLS_MIN_1_2 (0, default) or TSDBC_TLS_MIN_1_3 (1) */
    int tls_insecure_skip_verify; /* nonzero: disable server certificate and hostname verification (testing only) */
} tsdbc_options;
/* With credentials, a server that does not ask for a login (--no-auth) is used without one unless require_auth. */
int tsdbc_connect_opts(const char *host, int port, const tsdbc_options *o, tsdbc **out);
int tsdbc_connect_auth(const char *host, int port, const char *user, const char *password, tsdbc **out);
/* Nonzero if the connection is currently running over RDMA verbs. */
int tsdbc_is_rdma(const tsdbc *c);
/* Nonzero if the connection is currently running over TLS. */
int tsdbc_is_tls(const tsdbc *c);

/* Users and grants (tsdbd's USERS, managed over the wire by a superuser or a user with admin on a selector; a
 * tsdbd with --no-auth refuses these with TSDB_ERR_DENIED: use `tsdb <dir> user` there). Flags: TSDB_USER_SUPERUSER.
 * A grant's kind is TSDB_SEL_ALL, _PREFIX, _NAME or _GLOB (tsdb_protocol.h), rights TSDB_RIGHT_* bits. The
 * password never leaves the client: its verifier (a fresh 16-byte salt, iterations, 0 for 4096) is computed here;
 * a password outside the rule above is TSDB_ERR_INVALID. A grant read back may carry a kind or rights bits this
 * client does not know (a later server's): they are kept as they came. */
typedef struct tsdbc_user_grant {
    uint8_t kind, rights;
    char *selector; /* "" for all */
} tsdbc_user_grant;
typedef struct tsdbc_user {
    char *name;
    uint8_t flags;
    uint32_t ngrants;
    tsdbc_user_grant *grants;
} tsdbc_user;
int tsdbc_whoami(tsdbc *c, tsdbc_user **out); /* "" and TSDB_USER_SUPERUSER without login; free with tsdbc_users_free(out, 1) */
int tsdbc_user_list(tsdbc *c, tsdbc_user **out, size_t *n); /* the users this one may see (itself, whom it manages) */
void tsdbc_users_free(tsdbc_user *u, size_t n);
int tsdbc_user_create(tsdbc *c, const char *name, const char *password, uint32_t iterations, uint8_t flags);
int tsdbc_user_drop(tsdbc *c, const char *name);
int tsdbc_user_alter(tsdbc *c, const char *name, uint8_t flags);
int tsdbc_user_password(tsdbc *c, const char *name, const char *password, uint32_t iterations);
int tsdbc_grant(tsdbc *c, const char *name, uint8_t kind, const char *selector, uint8_t rights);
int tsdbc_revoke(tsdbc *c, const char *name, uint8_t kind, const char *selector, uint8_t rights);
/* Keepalive probes: idle_s of silence before the first, interval_s between
 * them, count unanswered before the connection is dropped; idle_s = 0 turns
 * keepalive off. */
int tsdbc_set_keepalive(tsdbc *c, int idle_s, int interval_s, int count);
void tsdbc_close(tsdbc *c); /* waits for pipelined inserts first; use tsdbc_wait to see their errors */
const char *tsdbc_strerror(int err); /* the client does not link the storage engine */

int tsdbc_series(tsdbc *c, const char *name, int create, tsdb_sid *id);
/* Creates the series in the volume `path` on the server (see tsdb_series_at), one the operator added with
 * `tsdb <dir> volume add`: tsdbd never adds one (TSDB_ERR_NOTFOUND). */
int tsdbc_series_at(tsdbc *c, const char *name, const char *path, tsdb_sid *id);
/* TSDB_ERR_INVALID if the name and its NUL do not fit in len bytes (65536 always do). */
int tsdbc_series_name(tsdbc *c, tsdb_sid id, char *buf, size_t len);

/* Inserts travel packed and zstd compressed (level -1 by default); 0 sends plain
 * arrays, which costs 16 bytes a row on the wire instead of a few, but no CPU.
 * Lower negative levels are faster; positive levels compress more. */
int tsdbc_set_compression(tsdbc *c, int level);
/* Bytes written to the server so far, frame headers included. */
uint64_t tsdbc_bytes_sent(const tsdbc *c);
/* Bounds every wait for the server (send or receive) to ms milliseconds; 0, the
 * default, waits forever. A call that times out returns TSDB_ERR_IO and the
 * connection is of no further use: the reply may still come, so every later
 * call on it fails with TSDB_ERR_IO too (as after any I/O or protocol error).
 * Close it and connect again. */
int tsdbc_set_timeout(tsdbc *c, int ms);

int tsdbc_insert(tsdbc *c, const tsdb_sid *series, const int64_t *ts, const float *values, size_t n);
int tsdbc_insert_series(tsdbc *c, tsdb_sid series, const int64_t *ts, const float *values, size_t n);
int tsdbc_insert_async(tsdbc *c, const tsdb_sid *series, const int64_t *ts, const float *values, size_t n);
int tsdbc_insert_series_async(tsdbc *c, tsdb_sid series, const int64_t *ts, const float *values, size_t n);
int tsdbc_wait(tsdbc *c);

/* ---- Protocol 13: errors with a body, retry, several nodes, TOPOLOGY and STATUS (docs/ha.md 9, 15.4) ----
 *
 * A request the server refuses before it does anything answers TSDB_ERR_UNAVAILABLE (the volume's storage is down or
 * recovering) or TSDB_ERR_MOVED (another node owns the volume): definitely not applied. The client sends it again,
 * after the retry_after_ms the reply names, until the time budget is spent (30 s; tsdbc_set_retry), and then returns
 * the status. A MOVED goes to the node it names, or another node of the connect string (tsdbc_connect_nodes), and
 * is sent again there. Pipelined inserts (tsdbc_insert_async) that were refused are sent again in order from the
 * first refused one, those acknowledged after it too (last write wins keeps that safe: the same rows, the same
 * order). Not retried: an UNAVAILABLE that names TSDB_WHY_LOST (the data will not come back), a query whose reply
 * has begun (rows were delivered), QUERY_MULTI, and an I/O error or
 * timeout (the request may have been applied: the caller decides). TSDB_ERR_PARTIAL and TSDB_ERR_DROPPED are
 * returned with their bodies; a server of one node never sends them. DROPPED rows are never to be sent again.
 * A single request that is refused for the whole budget costs that budget in latency: set it lower (or 0 for none)
 * for a caller that has its own retry.
 */
#define TSDBC_ERR_ENTRIES 16 /* entries of a body kept; the totals say how many there were */
typedef struct tsdbc_moved {
    uint16_t vol;
    uint32_t epoch;
    uint8_t flags; /* TSDB_MOVED_HANDOFF */
    uint32_t node_id;
    char addr[TSDB_ADDR_MAX + 1]; /* empty: not named */
} tsdbc_moved;
typedef struct tsdbc_err_info {
    int status;   /* TSDB_ERR_MOVED, _UNAVAILABLE, _PARTIAL, _DROPPED of the latest such reply; 0 before any */
    int has_body; /* 0: the server sent none (protocol 12) or it was malformed: only the status is known */
    unsigned nunavail, unavail_total; /* UNAVAILABLE entries (also PARTIAL's refused volumes) */
    tsdb_unavail unavail[TSDBC_ERR_ENTRIES];
    unsigned nmoved, moved_total;
    tsdbc_moved moved[TSDBC_ERR_ENTRIES];
    int has_resend;
    uint64_t resend_from; /* of an UNAVAILABLE or MOVED for a frame that carried a seq */
    unsigned nvols;       /* PARTIAL: the per-volume statuses, */
    tsdb_partial_vol vols[TSDBC_ERR_ENTRIES];
    uint32_t nrows;                /* the rows of the frame, */
    const uint8_t *not_applied;    /* and their bitmap (bit i set: row i not applied); valid until the next call */
    uint16_t dropped_vol;          /* DROPPED */
    int64_t dropped_before;
} tsdbc_err_info;
/* The latest such reply's body (a copy; not_applied points into the connection's buffer); its status. */
int tsdbc_last_error(const tsdbc *c, tsdbc_err_info *out);
/* The UNAVAILABLE entries of the latest reply, up to cap; *n is how many there were. INVALID if it was not UNAVAILABLE. */
int tsdbc_unavailable(const tsdbc *c, tsdb_unavail *e, unsigned cap, unsigned *n);
/* The time budget of the retries of one request in ms (default TSDB_BUDGET_MS). 0 turns retries off, which is
 * possible only while no request is in flight (it keeps its frame for a resend); TSDB_ERR_INVALID otherwise. */
int tsdbc_set_retry(tsdbc *c, int budget_ms);
/* Connects to "host:port,host:port,..." (IPv6 as [::1]:7070; the default port 7070): the list is shuffled once and
 * the first node that answers (HELLO and login) is the connection; a MOVED without an address, or one whose
 * address cannot be reached, goes on to the next node. TSDB_ERR_IO when none answers. The password is kept
 * (and wiped at tsdbc_close) for the reconnects. */
int tsdbc_connect_nodes(const char *nodes, const tsdbc_options *o, tsdbc **out);

typedef struct tsdbc_node {
    uint32_t node_id;
    int alive;
    char addr[TSDB_ADDR_MAX + 1]; /* empty: the node you are connected to */
} tsdbc_node;
typedef struct tsdbc_vol {
    uint16_t vol;
    uint8_t role, health; /* TSDB_ROLE_*, TSDB_HEALTH_* */
    uint32_t epoch;
    uint8_t reason; /* TSDB_WHY_* */
    uint16_t domain; /* 0xffff: unknown */
    int64_t since_ms;
    uint32_t owner;  /* the node_id of this entry's member (a cluster node lists one entry per replica: the volume's
                      * leader is the entry whose role is OWNER) */
    uint16_t server;
    char addr[TSDB_ADDR_MAX + 1]; /* that member's client address; empty: the node that answered */
    char *path; /* the volume's directory; empty unless the user is a superuser */
    /* Protocol >= 19 redundancy margins (0 / TSDB_TOPO_YOUNG_NA from servers below 19): */
    int16_t young_margin;
    int16_t settled_margin;
    uint8_t settled_tier; /* TSDB_TOPO_TIER_* */
    uint8_t margin_flags; /* TSDB_TOPO_YOUNG_NA */
} tsdbc_vol;
typedef struct tsdbc_topology {
    uint64_t gen;
    size_t nnodes, nvols;
    tsdbc_node *nodes;
    tsdbc_vol *vols;
} tsdbc_topo;
/* TOPOLOGY (protocol 13): TSDB_ERR_INVALID from an older server. Free with tsdbc_topology_free. */
int tsdbc_topology(tsdbc *c, tsdbc_topo **out);
void tsdbc_topology_free(tsdbc_topo *t);
/* STATUS (a superuser; protocol 13): key=value lines, malloc'd and NUL terminated (free it). */
int tsdbc_status(tsdbc *c, char **text);


int tsdbc_query_raw(tsdbc *c, tsdb_sid series, int64_t start, int64_t end, tsdb_raw_fn fn, void *ctx);
int tsdbc_query_points(tsdbc *c, tsdb_sid series, int64_t start, int64_t end, tsdb_points *out);
int tsdbc_query_agg(tsdbc *c, tsdb_sid series, int64_t start, int64_t end, int64_t interval_ms, tsdb_bucket **out,
                    size_t *nout);
/* With order and limit, as tsdb_query_agg_ex (opts NULL: as tsdbc_query_agg). */
int tsdbc_query_agg_ex(tsdbc *c, tsdb_sid series, int64_t start, int64_t end, int64_t interval_ms,
                       const tsdb_query_opts *opts, tsdb_bucket **out, size_t *nout);
/* Ordering, limits and calendar grouping, as tsdb_query_raw_ex / tsdb_query_group_ex. */
int tsdbc_query_raw_ex(tsdbc *c, tsdb_sid series, int64_t start, int64_t end, const tsdb_query_opts *opts,
                       tsdb_raw_fn fn, void *ctx);
int tsdbc_query_points_ex(tsdbc *c, tsdb_sid series, int64_t start, int64_t end, const tsdb_query_opts *opts,
                          tsdb_points *out);
/* With a time zone in `group`, the client computes the UTC bounds of the
 * local periods (tsdb_calendar.h) and asks for those: the server knows UTC only. */
int tsdbc_query_group(tsdbc *c, tsdb_sid series, int64_t start, int64_t end, const tsdb_group *group,
                      const tsdb_query_opts *opts, tsdb_bucket **out, size_t *nout);
/* Buckets beginning at given UTC instants, as tsdb_query_bounds. */
int tsdbc_query_bounds(tsdbc *c, tsdb_sid series, int64_t start, int64_t end, const int64_t *bounds, size_t n,
                       const tsdb_query_opts *opts, tsdb_bucket **out, size_t *nout);
/* The spread (range, variances, standard deviations), as tsdb_query_spread,
 * _spread_group and _spread_bounds (tsdb.h); a group in a time zone other than
 * UTC is turned into bounds here. */
int tsdbc_query_spread(tsdbc *c, tsdb_sid series, int64_t start, int64_t end, int64_t interval_ms,
                       const tsdb_query_opts *opts, tsdb_spread_bucket **out, size_t *nout);
int tsdbc_query_spread_group(tsdbc *c, tsdb_sid series, int64_t start, int64_t end, const tsdb_group *group,
                             const tsdb_query_opts *opts, tsdb_spread_bucket **out, size_t *nout);
int tsdbc_query_spread_bounds(tsdbc *c, tsdb_sid series, int64_t start, int64_t end, const int64_t *bounds,
                              size_t n, const tsdb_query_opts *opts, tsdb_spread_bucket **out, size_t *nout);
/* The first and the last value of every bucket after its aggregates, as tsdb_query_first_last, _group and _bounds
 * (tsdb.h); a group in a time zone other than UTC is turned into bounds here. These, tsdbc_query_resample and a filter
 * in tsdb_query_opts need a server of protocol 18: an older one gets nothing and the call is TSDB_ERR_INVALID. */
int tsdbc_query_first_last(tsdbc *c, tsdb_sid series, int64_t start, int64_t end, int64_t interval_ms,
                           const tsdb_query_opts *opts, tsdb_first_last_bucket **out, size_t *nout);
int tsdbc_query_first_last_group(tsdbc *c, tsdb_sid series, int64_t start, int64_t end, const tsdb_group *group,
                                 const tsdb_query_opts *opts, tsdb_first_last_bucket **out, size_t *nout);
int tsdbc_query_first_last_bounds(tsdbc *c, tsdb_sid series, int64_t start, int64_t end, const int64_t *bounds,
                                  size_t n, const tsdb_query_opts *opts, tsdb_first_last_bucket **out, size_t *nout);
/* Time-weighted averages, as tsdb_query_twa, _twa_group and _twa_bounds (tsdb.h);
 * a group in a time zone other than UTC is turned into bounds here. */
int tsdbc_query_twa(tsdbc *c, tsdb_sid series, int64_t start, int64_t end, int64_t interval_ms,
                    const tsdb_twa_opts *opts, tsdb_twa_bucket **out, size_t *nout);
int tsdbc_query_twa_group(tsdbc *c, tsdb_sid series, int64_t start, int64_t end, const tsdb_group *group,
                          const tsdb_twa_opts *opts, tsdb_twa_bucket **out, size_t *nout);
int tsdbc_query_twa_bounds(tsdbc *c, tsdb_sid series, int64_t start, int64_t end, const int64_t *bounds, size_t n,
                           const tsdb_twa_opts *opts, tsdb_twa_bucket **out, size_t *nout);

/* Value types and nulls, as tsdb_series_create,
 * tsdb_insert_values, tsdb_query_values and the state dictionary. */
int tsdbc_series_create(tsdbc *c, const char *name, tsdb_type type, const char *path, tsdb_sid *id);
int tsdbc_series_create_ex(tsdbc *c, const char *name, tsdb_type type, const char *path, uint32_t flags, tsdb_sid *id);
int tsdbc_series_type(tsdbc *c, tsdb_sid id, tsdb_type *type);
int tsdbc_series_flags(tsdbc *c, tsdb_sid id, uint32_t *flags);

typedef struct tsdbc_series_entry {
    tsdb_sid id;
    tsdb_type type;
    uint32_t flags;
    char *name;
} tsdbc_series_entry;
int tsdbc_series_list(tsdbc *c, const char *prefix, uint32_t limit, uint64_t cursor, tsdbc_series_entry **out,
                      size_t *nout, uint64_t *next_cursor);
void tsdbc_series_list_free(tsdbc_series_entry *entries, size_t n);

int tsdbc_counter_add(tsdbc *c, tsdb_sid series, int64_t ts, int64_t delta);
int tsdbc_counter_add_batch(tsdbc *c, tsdb_sid series, const int64_t *ts, const int64_t *deltas, size_t n);
int tsdbc_counter_total(tsdbc *c, tsdb_sid series, int64_t start, int64_t end, int64_t *total);
int tsdbc_insert_values(tsdbc *c, const tsdb_sid *series, const int64_t *ts, const tsdb_values *values, size_t n);
int tsdbc_insert_series_values(tsdbc *c, tsdb_sid series, const int64_t *ts, const tsdb_values *values, size_t n);
int tsdbc_insert_values_async(tsdbc *c, const tsdb_sid *series, const int64_t *ts, const tsdb_values *values,
                              size_t n);
int tsdbc_insert_series_values_async(tsdbc *c, tsdb_sid series, const int64_t *ts, const tsdb_values *values,
                                     size_t n);
/* Write-flag variants (wflags: 0 or TSDB_WRITE_EXACT; TSDB_WRITE_EXACT requires protocol >= 17 and TSDB_RIGHT_RETENTION). */
int tsdbc_insert_values_ex(tsdbc *c, const tsdb_sid *series, const int64_t *ts, const tsdb_values *values, size_t n,
                           uint32_t wflags);
int tsdbc_insert_series_values_ex(tsdbc *c, tsdb_sid series, const int64_t *ts, const tsdb_values *values, size_t n,
                                  uint32_t wflags);
int tsdbc_insert_values_async_ex(tsdbc *c, const tsdb_sid *series, const int64_t *ts, const tsdb_values *values,
                                 size_t n, uint32_t wflags);
int tsdbc_insert_series_values_async_ex(tsdbc *c, tsdb_sid series, const int64_t *ts, const tsdb_values *values,
                                        size_t n, uint32_t wflags);
int tsdbc_query_values(tsdbc *c, tsdb_sid series, int64_t start, int64_t end, const tsdb_query_opts *opts,
                       tsdb_values_fn fn, void *ctx);
/* The server's protocol version from HELLO (asked once per connection; 1 for a
 * server that predates HELLO), after waiting for pipelined inserts; 0 if the
 * connection failed. */
uint32_t tsdbc_server_version(tsdbc *c);
/* LTTB downsampling, as tsdb_query_lttb. */
int tsdbc_query_lttb(tsdbc *c, tsdb_sid series, int64_t start, int64_t end, size_t threshold, tsdb_values_fn fn,
                     void *ctx);
/* Newest first or cut to a limit, as tsdb_query_lttb_ex. */
int tsdbc_query_lttb_ex(tsdbc *c, tsdb_sid series, int64_t start, int64_t end, size_t threshold,
                        const tsdb_query_opts *opts, tsdb_values_fn fn, void *ctx);
/* Values on a regular grid, as tsdb_query_resample. */
int tsdbc_query_resample(tsdbc *c, tsdb_sid series, int64_t start, int64_t end, int64_t step_ms,
                         const tsdb_resample_opts *opts, tsdb_values_fn fn, void *ctx);
int tsdbc_state(tsdbc *c, tsdb_sid series, const char *name, uint32_t *code);
int tsdbc_state_lookup(tsdbc *c, tsdb_sid series, const char *name, uint32_t *code);
int tsdbc_state_name(tsdbc *c, tsdb_sid series, uint32_t code, char *buf, size_t len);

/* What the server did for this connection's previous query (tsdb_last_query_stats there). */
int tsdbc_last_query_stats(tsdbc *c, tsdb_query_stats *st);

/* Deletes, replaces and retention, as tsdb_delete_range, tsdb_replace_range, tsdb_set_retention and
 * tsdb_get_retention. A replace travels as
 * one frame, so n is limited by the frame size (about 256 MiB). */
int tsdbc_delete_range(tsdbc *c, tsdb_sid series, int64_t start, int64_t end);
int tsdbc_replace_range(tsdbc *c, tsdb_sid series, int64_t start, int64_t end, const int64_t *ts,
                        const tsdb_values *values, size_t n);
int tsdbc_replace_range_ex(tsdbc *c, tsdb_sid series, int64_t start, int64_t end, const int64_t *ts,
                           const tsdb_values *values, size_t n, uint32_t wflags);

/* Opt-in error-bounded lossy compression (protocol 17; older servers return TSDB_ERR_INVALID and send nothing).
 * Every standard creation API stays 100% lossless (TSDB_LOSSY_NONE). */
int tsdbc_series_create_lossy(tsdbc *c, const char *name, tsdb_type type, const char *path, uint32_t flags,
                              const tsdb_lossy *lossy, tsdb_sid *id);
int tsdbc_series_create_lossy_history(tsdbc *c, const char *name, tsdb_type type, const char *path, uint32_t flags,
                                      const tsdb_lossy *hist, size_t nhist, tsdb_sid *id);
int tsdbc_series_set_lossy(tsdbc *c, tsdb_sid id, const tsdb_lossy *lossy, int64_t *eff_from_ts);
/* Pre-validates duplicate ids across the full list before sending (W14), chunks over TSDB_LOSSY_MULTI_MAX,
 * and returns TSDB_ERR_PARTIAL if any failure occurs after an earlier chunk applied (`*done` reports applied count). */
int tsdbc_series_set_lossy_multi(tsdbc *c, const tsdb_sid *ids, size_t n, const tsdb_lossy *lossy,
                                 int64_t *eff_from_ts, size_t *done);
int tsdbc_series_lossy(tsdbc *c, tsdb_sid id, tsdb_lossy *out);
int tsdbc_series_lossy_history(tsdbc *c, tsdb_sid id, tsdb_lossy *out, size_t cap, size_t *count);
int tsdbc_series_lossy_bound(tsdbc *c, tsdb_sid id, int64_t start, int64_t end, double *max_abs, double *max_rel,
                             uint32_t *flags);
/* Rule-based lossy defaults (protocol 17; older servers return TSDB_ERR_INVALID and send nothing). */
int tsdbc_lossy_rule_add(tsdbc *c, uint32_t volume, uint32_t sel_kind, const char *pattern, const tsdb_lossy *cfg,
                         uint32_t flags, uint64_t *rule_id);
int tsdbc_lossy_rule_drop(tsdbc *c, uint32_t volume, uint64_t rule_id);
int tsdbc_lossy_rule_list(tsdbc *c, uint32_t volume, tsdb_lossy_rule *out, size_t cap, size_t *count);
/* Age-based summary policies and rules (protocol 17; older servers return TSDB_ERR_INVALID and send nothing). */
int tsdbc_series_set_summary(tsdbc *c, tsdb_sid id, const tsdb_summary_policy *policy);
int tsdbc_series_summary(tsdbc *c, tsdb_sid id, tsdb_summary_policy *out);
int tsdbc_summary_rule_add(tsdbc *c, uint32_t volume, uint32_t sel_kind, const char *pattern,
                           const tsdb_summary_policy *policy, uint32_t flags, uint64_t *rule_id);
int tsdbc_summary_rule_drop(tsdbc *c, uint32_t volume, uint64_t rule_id);
int tsdbc_summary_rule_list(tsdbc *c, uint32_t volume, tsdb_summary_rule *out, size_t cap, size_t *count);
/* Client-side deadband / swinging-door filter helpers (protocol 17+).
 * Note: declaring a filter on the server requires TSDB_RIGHT_RETENTION (plus create/write as needed). */
/* Declares a DEADBAND or SWINGDOOR filter on an existing series from TSDB_LOSSY_TS_NOW. */
int tsdbc_filter_declare(tsdbc *c, tsdb_sid series, const tsdb_filter_cfg *cfg, int64_t *eff_from_ts);
/* Creates a float32/float64 series with a declared DEADBAND or SWINGDOOR filter from TSDB_LOSSY_TS_ALL. */
int tsdbc_series_create_filtered(tsdbc *c, const char *name, tsdb_type type, const char *path, uint32_t flags,
                                 const tsdb_filter_cfg *cfg, tsdb_sid *id);
/* Filters float32/float64 samples through f (flushing pending swinging-door point when flush is true)
 * and sends any kept rows via tsdbc_insert_series_values. On error, f is rolled back to its pre-call
 * state so the caller can safely retry the call. */
int tsdbc_insert_series_filtered(tsdbc *c, tsdb_sid series, tsdb_filter *f, const int64_t *ts,
                                 const tsdb_values *values, size_t n, bool flush);
int tsdbc_set_retention(tsdbc *c, tsdb_sid series, int64_t limit_ms);
/* Sets a persistent default retention for existing and future series across existing volumes
 * (in a cluster, fans out to all existing volumes; partial on error and idempotent to retry;
 * re-run after adding new cluster volumes). _vol targets a single volume. */
int tsdbc_set_retention_all(tsdbc *c, int64_t limit_ms);
int tsdbc_set_retention_all_vol(tsdbc *c, uint32_t vol, int64_t limit_ms);
/* Pre-validates and sets retention on a list of series (splits lists over TSDB_RETENTION_MULTI_MAX
 * across requests; not atomic across series or chunks, idempotent to retry). On a cluster single
 * connection, all ids in one request must belong to volumes led by the same node (otherwise
 * TSDB_ERR_INVALID); group ids by volume or use ClusterClient when spanning leaders. */
int tsdbc_set_retention_multi(tsdbc *c, const tsdb_sid *series, size_t n, int64_t limit_ms);
int tsdbc_get_retention(tsdbc *c, tsdb_sid series, int64_t *limit_ms);

/* Many series in one request, with
 * the types, calls and statuses of tsdb_query_multi (tsdb.h). mo->threads and mo->max_rows go to the server
 * (0: its --request-threads and --multi-max-rows; larger values are clamped there); mo->cancelled is polled after
 * each delivery; the other hooks are the server's own. A list over 65,536 series goes in several requests, with
 * the indexes running on. Local periods (q->group with a zone other than UTC) cost two more requests (the first
 * and last row of every series) to make one union of UTC bounds, which the server trims per series; bounds too
 * many for a frame go series by series. fn returning nonzero sends CANCEL, reads the rest of the reply and
 * returns TSDB_ERR_STOPPED; the connection stays usable. */
int tsdbc_query_multi(tsdbc *c, const tsdb_multi_query *q, const tsdb_sid *series, size_t n,
                      const tsdb_multi_opts *mo, tsdb_multi_fn fn, void *ctx);
/* The same into out[n], as tsdb_query_multi_collect; free with tsdbc_series_results_free (the client does not
 * link the engine). On TSDB_ERR_STOPPED or TOO_MANY_BUCKETS out holds the series answered before. */
int tsdbc_query_multi_collect(tsdbc *c, const tsdb_multi_query *q, const tsdb_sid *series, size_t n,
                              const tsdb_multi_opts *mo, tsdb_series_result **out);
void tsdbc_series_results_free(tsdb_series_result *r, size_t n);

/* The change feed (tsdb_feed_open in tsdb.h has the rules, the selection and the cursors; opts->accept must be NULL).
 * Calls fn for each event as it is written on the server, for as long as the stream lasts; what *ev points at holds until
 * fn returns. fn returning nonzero ends it (CANCEL; the connection stays usable) and the call returns TSDB_ERR_STOPPED. Beside
 * the kinds of tsdb_feed_next it gets TSDB_FEED_POS: at the start, about once a second while the server writes and at
 * least every 5 s when nothing does, so fn can store a position, or stop, in a quiet database too.
 *
 * To lose nothing and see nothing twice: store the position together with what the events did, and give it as a cursor
 * the next time. {feed_id, event, check, volume} of any event is one (events of a large insert below its group_last go on
 * inside it), and so is a POS. The call returns the status that ended the stream: an I/O error when the connection was
 * lost (connect again and go on from the last position; the client never does so by itself), TSDB_ERR_UNAVAILABLE when the
 * server stops, TSDB_ERR_NOMEM when it serves --feed-streams streams already, the last volume's END status
 * (TSDB_ERR_INVALID: no feed), TSDB_ERR_DENIED when opts->ids names a series the user may not read; events of
 * others are left out. Needs protocol 18 (TSDB_ERR_INVALID below) and a connection of its own; a tsdbc_set_timeout
 * must be well above 5 s. */
typedef int (*tsdbc_feed_fn)(void *ctx, const tsdb_feed_event *ev);
int tsdbc_feed(tsdbc *c, const tsdb_feed_opts *opts, tsdbc_feed_fn fn, void *ctx);
/* Like tsdbc_feed, resuming from durable slot `slot` (Protocol 19; slot == NULL is identical to tsdbc_feed). */
int tsdbc_feed_slot(tsdbc *c, const char *slot, const tsdb_feed_opts *opts, tsdbc_feed_fn fn, void *ctx);
/* The feed of every volume, into out[0 .. cap): *n is how many the database has. Protocol 18. */
int tsdbc_feed_info(tsdbc *c, tsdb_feed_info *out, uint32_t *volumes, size_t cap, size_t *n);
/* Durable change-feed slot operations (Protocol 19). */
int tsdbc_feed_advance(tsdbc *c, const char *name, const tsdb_feed_cursor *cursors, size_t n, uint32_t flags);
int tsdbc_feed_slot_create(tsdbc *c, const tsdb_feed_slot_spec *spec, uint32_t flags, tsdb_feed_cursor *start,
                           size_t cap, size_t *nout);
int tsdbc_feed_slot_drop(tsdbc *c, const char *name);
int tsdbc_feed_slot_list(tsdbc *c, tsdb_feed_slot_info **out, size_t *nout);
void tsdbc_feed_slot_list_free(tsdb_feed_slot_info *list, size_t n);

/* The newest value of each series, as tsdb_latest (tsdb.h; out[i] for ids[i], n up to 1 << 20, opts NULL: no bound,
 * the newest non-null value). Needs a server that speaks protocol 14: against an older one the call fails with
 * TSDB_ERR_INVALID and sends nothing. A series the user may not read answers status TSDB_ERR_DENIED whether or not it
 * exists; one that does not exist (for a user with `read` on all) TSDB_ERR_NOTFOUND (kind NONE, type 0). A read-only
 * request: UNAVAILABLE and MOVED before the first reply frame are retried as for other reads. */
int tsdbc_latest(tsdbc *c, const tsdb_sid *ids, size_t n, const tsdb_latest_opts *opts, tsdb_latest_result *out);
/* The same by name. A name is resolved once per connection (tsdbc_series without create) and its id kept, since an id
 * never changes meaning; the names not known yet are looked up together (up to 256 requests out before their replies
 * are read), not one round trip each. A name that does not resolve answers NOTFOUND or DENIED in its own out[i]; an
 * empty, NULL or over-long (above 65,535 bytes) name answers TSDB_ERR_INVALID in its record. As in tsdb_latest,
 * opts->ends replaces opts->end: end is not looked at when ends is set. */
int tsdbc_latest_by_name(tsdbc *c, const char *const *names, size_t n, const tsdb_latest_opts *opts,
                         tsdb_latest_result *out);

/* ---- statistics over the network (protocol 15, docs/design-stats.md 5.1; the calls need a server that speaks 15:
 * against an older one they fail with TSDB_ERR_INVALID and send nothing) ----
 * The storage numbers of series, as tsdb_series_stats (tsdb.h; out[i] for ids[i]). Any n: the call sends up to 65,536 ids
 * (1,024 with TSDB_SSTAT_REQ_RESIDENT) at a time and asks again for what the server's work budget left. A series the
 * user may not read is TSDB_ERR_DENIED in its record, whether it exists or not. */
int tsdbc_series_stats(tsdbc *c, const tsdb_sid *ids, size_t n, int flags, tsdb_series_stat *out);

/* One hot-list entry of a tenant row: kind TSDB_HOT_READS, _WRITES or _BYTES_PER_ROW; id 0 is the threshold (the
 * `estimate` an unlisted series weighs at most), which only a user who reads everything gets, with the error bounds. */
typedef struct tsdbc_hot {
    uint8_t kind;
    tsdb_sid id;
    uint64_t estimate, error;
} tsdbc_hot;

/* What a tenant admin's own requests cost, per tenant (the CALLER numbers of the summed row, in the wire's order). */
typedef struct tsdbc_tenant_caller {
    uint64_t requests_query, requests_insert, requests_delete, requests_admin, requests_other;
    uint64_t rows_decoded, rows_from_stats, rows_from_memtable, bytes_read, result_rows, query_us;
    uint64_t inserted_rows, inserted_bytes;
    uint64_t errors_invalid, errors_notfound, errors_io, errors_other;
    uint64_t denied_requests, denied_series, failed_logins;
} tsdbc_tenant_caller;

typedef struct tsdbc_tenant_row {
    int32_t status;       /* 0, TSDB_ERR_DENIED, TSDB_ERR_NOTFOUND (a tenant not in the list), or INVALID (a volume) */
    uint32_t volume;      /* TSDB_TENANT_VOLUME_SUM for the tenant's summed row, else a volume's number */
    char *prefix;         /* NUL-terminated; "" is the tenant "(none)" */
    size_t prefix_len;
    tsdb_tenant_stats st; /* flags (TSDB_TENANT_PARTIAL), generation and list_hash from the reply; 0 when status is not 0 */
    int has_caller;       /* the summed row of a request with TSDB_TSTATS_CALLER */
    tsdbc_tenant_caller caller;
    tsdbc_hot *hot;       /* the summed row of a request with TSDB_TSTATS_HOT */
    size_t nhot;
} tsdbc_tenant_row;

typedef struct tsdbc_tenant_result {
    uint32_t flags;       /* TSDB_TSTATS_PARTIAL, TSDB_TSTATS_INGEST_APPROX */
    uint32_t generation;  /* of the tenant list */
    uint64_t list_hash;
    uint64_t parts_counted, parts_listed; /* 0 unless the user is a superuser or reads all series */
    tsdbc_tenant_row *rows;
    size_t nrows;
} tsdbc_tenant_result;

/* The per-tenant statistics (tsdb_tenant_stats_get, tsdb_hot_series). prefixes[0..n): the tenants asked for (NULL or ""
 * is "(none)"); n = 0 asks for every tenant the user may see. flags: TSDB_TSTATS_VOLUMES, _HOT, _CALLER; k: hot entries
 * per kind (at most 256). The call follows the server's cursor, so the result holds every row (a reply stops at 64 MB).
 * Free it with tsdbc_tenant_result_free. */
int tsdbc_tenant_stats(tsdbc *c, const char *const *prefixes, size_t n, int flags, unsigned k, tsdbc_tenant_result *out);
void tsdbc_tenant_result_free(tsdbc_tenant_result *r);

int tsdbc_commit(tsdbc *c);
int tsdbc_flush(tsdbc *c);
int tsdbc_optimize(tsdbc *c);
int tsdbc_stats(tsdbc *c, tsdb_stats *st);

/* ---- Human-readable duration helpers & designated-initializer query wrappers ---- */

#ifndef TSDB_MS
#define TSDB_MS(n)      ((int64_t)(n))
#define TSDB_SECONDS(n) ((int64_t)(n) * 1000LL)
#define TSDB_MINUTES(n) ((int64_t)(n) * 60LL * 1000LL)
#define TSDB_HOURS(n)   ((int64_t)(n) * 3600LL * 1000LL)
#define TSDB_DAYS(n)    ((int64_t)(n) * 86400LL * 1000LL)
#endif

/*
 * Self-describing request for time-weighted averages:
 *
 *   tsdbc_twa_request req = {
 *       .series        = flow,
 *       .start_ms      = start,
 *       .end_ms        = end,
 *       .every_ms      = TSDB_HOURS(1),
 *       .interpolation = TSDB_TWA_LINEAR,
 *       .max_gap_ms    = TSDB_MINUTES(10),
 *   };
 *   tsdbc_time_weighted_average(client, &req, &buckets, &count);
 */
typedef struct tsdbc_twa_request {
    tsdb_sid series;
    int64_t start_ms;
    int64_t end_ms;
    int all_time;               /* nonzero: ignore start_ms/end_ms and query [INT64_MIN, INT64_MAX) */
    int64_t every_ms;           /* fixed bucket width in ms (0: single bucket) */
    const tsdb_group *calendar; /* optional calendar grouping (overrides every_ms) */
    const int64_t *bounds;      /* optional explicit bucket start timestamps (overrides calendar/every_ms) */
    size_t nbounds;
    tsdb_twa_method interpolation; /* TSDB_TWA_STEP (default 0) or TSDB_TWA_LINEAR */
    int64_t max_gap_ms;         /* gaps longer than this are stale/ignored (0: no limit) */
    int newest_first;           /* nonzero: TSDB_DESC, 0: TSDB_ASC */
    size_t limit;               /* 0: all buckets */
} tsdbc_twa_request;

typedef struct tsdbc_agg_request {
    tsdb_sid series;
    int64_t start_ms;
    int64_t end_ms;
    int all_time;
    int64_t every_ms;
    const tsdb_group *calendar;
    const int64_t *bounds;
    size_t nbounds;
    int newest_first;
    size_t limit;
    tsdb_value_filter filter;   /* zeroed: every value */
} tsdbc_agg_request;

typedef struct tsdbc_downsample_request {
    tsdb_sid series;
    int64_t start_ms;
    int64_t end_ms;
    int all_time;
    size_t max_points;          /* LTTB target point count (at least 3) */
    int newest_first;
    size_t limit;
    tsdb_value_filter filter;   /* zeroed: every value */
} tsdbc_downsample_request;

typedef struct tsdbc_points_request {
    tsdb_sid series;
    int64_t start_ms;
    int64_t end_ms;
    int all_time;
    int newest_first;
    size_t limit;
    tsdb_value_filter filter;   /* zeroed: every value */
} tsdbc_points_request;

static inline int tsdbc_time_weighted_average(tsdbc *c, const tsdbc_twa_request *req, tsdb_twa_bucket **out,
                                              size_t *nout)
{
    if (!req)
        return TSDB_ERR_INVALID;
    int64_t s = req->all_time ? INT64_MIN : req->start_ms;
    int64_t e = req->all_time ? INT64_MAX : req->end_ms;
    tsdb_twa_opts opts;
    memset(&opts, 0, sizeof opts);
    opts.method = req->interpolation;
    opts.max_gap_ms = req->max_gap_ms;
    opts.order = req->newest_first ? TSDB_DESC : TSDB_ASC;
    opts.limit = req->limit;
    opts.no_stats = 0;
    if (req->bounds)
        return tsdbc_query_twa_bounds(c, req->series, s, e, req->bounds, req->nbounds, &opts, out, nout);
    if (req->calendar)
        return tsdbc_query_twa_group(c, req->series, s, e, req->calendar, &opts, out, nout);
    return tsdbc_query_twa(c, req->series, s, e, req->every_ms, &opts, out, nout);
}

static inline int tsdbc_aggregate(tsdbc *c, const tsdbc_agg_request *req, tsdb_bucket **out, size_t *nout)
{
    if (!req)
        return TSDB_ERR_INVALID;
    int64_t s = req->all_time ? INT64_MIN : req->start_ms;
    int64_t e = req->all_time ? INT64_MAX : req->end_ms;
    tsdb_query_opts opts;
    memset(&opts, 0, sizeof opts);
    opts.order = req->newest_first ? TSDB_DESC : TSDB_ASC;
    opts.limit = req->limit;
    opts.filter = req->filter;
    if (req->bounds)
        return tsdbc_query_bounds(c, req->series, s, e, req->bounds, req->nbounds, &opts, out, nout);
    if (req->calendar)
        return tsdbc_query_group(c, req->series, s, e, req->calendar, &opts, out, nout);
    return tsdbc_query_agg_ex(c, req->series, s, e, req->every_ms, &opts, out, nout);
}

static inline int tsdbc_spread(tsdbc *c, const tsdbc_agg_request *req, tsdb_spread_bucket **out, size_t *nout)
{
    if (!req)
        return TSDB_ERR_INVALID;
    int64_t s = req->all_time ? INT64_MIN : req->start_ms;
    int64_t e = req->all_time ? INT64_MAX : req->end_ms;
    tsdb_query_opts opts;
    memset(&opts, 0, sizeof opts);
    opts.order = req->newest_first ? TSDB_DESC : TSDB_ASC;
    opts.limit = req->limit;
    opts.filter = req->filter;
    if (req->bounds)
        return tsdbc_query_spread_bounds(c, req->series, s, e, req->bounds, req->nbounds, &opts, out, nout);
    if (req->calendar)
        return tsdbc_query_spread_group(c, req->series, s, e, req->calendar, &opts, out, nout);
    return tsdbc_query_spread(c, req->series, s, e, req->every_ms, &opts, out, nout);
}

/* Every bucket with its first and last value: candles, and the change of a meter */
static inline int tsdbc_first_last(tsdbc *c, const tsdbc_agg_request *req, tsdb_first_last_bucket **out, size_t *nout)
{
    if (!req)
        return TSDB_ERR_INVALID;
    int64_t s = req->all_time ? INT64_MIN : req->start_ms;
    int64_t e = req->all_time ? INT64_MAX : req->end_ms;
    tsdb_query_opts opts;
    memset(&opts, 0, sizeof opts);
    opts.order = req->newest_first ? TSDB_DESC : TSDB_ASC;
    opts.limit = req->limit;
    opts.filter = req->filter;
    if (req->bounds)
        return tsdbc_query_first_last_bounds(c, req->series, s, e, req->bounds, req->nbounds, &opts, out, nout);
    if (req->calendar)
        return tsdbc_query_first_last_group(c, req->series, s, e, req->calendar, &opts, out, nout);
    return tsdbc_query_first_last(c, req->series, s, e, req->every_ms, &opts, out, nout);
}

static inline int tsdbc_downsample(tsdbc *c, const tsdbc_downsample_request *req, tsdb_values_fn fn, void *ctx)
{
    if (!req)
        return TSDB_ERR_INVALID;
    int64_t s = req->all_time ? INT64_MIN : req->start_ms;
    int64_t e = req->all_time ? INT64_MAX : req->end_ms;
    tsdb_query_opts opts;
    memset(&opts, 0, sizeof opts);
    opts.order = req->newest_first ? TSDB_DESC : TSDB_ASC;
    opts.limit = req->limit;
    opts.filter = req->filter;
    return tsdbc_query_lttb_ex(c, req->series, s, e, req->max_points, &opts, fn, ctx);
}

static inline int tsdbc_read_points(tsdbc *c, const tsdbc_points_request *req, tsdb_points *out)
{
    if (!req)
        return TSDB_ERR_INVALID;
    int64_t s = req->all_time ? INT64_MIN : req->start_ms;
    int64_t e = req->all_time ? INT64_MAX : req->end_ms;
    tsdb_query_opts opts;
    memset(&opts, 0, sizeof opts);
    opts.order = req->newest_first ? TSDB_DESC : TSDB_ASC;
    opts.limit = req->limit;
    opts.filter = req->filter;
    return tsdbc_query_points_ex(c, req->series, s, e, &opts, out);
}

#ifdef __cplusplus
}
#endif

#endif
