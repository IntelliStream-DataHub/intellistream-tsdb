/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Login and access control in tsdbd (docs/design-auth.md §3 and §5): the table of what each op needs, SCRAM-SHA-256
 * on the server side, the users of USERS (a snapshot for logins, so USERS I/O never holds them up), and the rights
 * map each logged-in user's connections share. tsdbd.c calls auth_admit before every request and the auth_* checks where series ids are only known
 * inside a request (a row per series, QUERY_MULTI).
 */
#ifndef TSDBD_AUTH_H
#define TSDBD_AUTH_H

#include "tsdb.h"
#include "users.h"

#include <stdatomic.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

/* What an op needs (A14): before login only, any login, rights on its series, superuser, ... An op without an
 * entry (who == P_NONE) is refused with TSDB_ERR_DENIED. */
enum { P_NONE, P_ANY, P_PRE, P_LOGIN, P_SERIES, P_SUPER, P_STATS, P_COMMIT, P_ADMIN };
/* Where its series are: an id at payload offset 0 or 8 (at 8: TSDB_MANY_SERIES means an id per row, checked by
 * the handler), a name after u8, u16 len (offset 3), QUERY_MULTI's ids (the handler), none. */
enum { W_NONE, W_ID0, W_ID8, W_NAME3, W_NAME4, W_MULTI };
/* How the op answers an error: a status, a raw chunk (u8 last, u32 n), a values chunk (8 bytes), QUERY_MULTI's END. */
enum { S_STATUS, S_RAW, S_VALUES, S_MULTI, S_LATEST };
#define NEED_ANY 0x80 /* any right on the series */

typedef struct auth_op {
    uint8_t who, where, shape;
    uint8_t need;     /* R_* bits, or NEED_ANY */
    uint8_t create_at; /* 1 + the offset of a u8 `create` that raises the need to R_INSERT (SERIES, STATE); 0 none */
} auth_op;

extern const auth_op auth_ops[256];

typedef struct auth_user auth_user;

enum { AS_NONE, AS_STARTED, AS_IN, AS_FAILED };

/* One connection's login (worker side: requests of a connection run one at a time). */
typedef struct auth_conn {
    uint8_t state;
    auth_user *au; /* logged in as; NULL before login and with --no-auth (no checks) */
    uint64_t last_id; /* the previous id checked and its map byte: a run of rows of one series costs one compare */
    uint8_t last_byte;
    /* between AUTH_START and AUTH_CONTINUE */
    uint32_t uid; /* 0: a name not in USERS (the mock verifier, A4) */
    uint8_t stored_key[32], server_key[32];
    char *msg; /* client-first-message-bare "," server-first-message */
    size_t msg_len;
    char nonce[320];
    size_t nonce_len;
    char name[USER_NAME_MAX + 1];
    bool tls_plus;          /* connection carries TLS channel binding (tls-server-end-point) */
    bool using_plus;        /* login in progress selected SCRAM-SHA-256-PLUS */
    bool gs2_y;             /* login in progress sent GS2 header "y,," (valid only when !tls_plus) */
    bool ext_login;         /* login in progress resolved from auth_ext_ops (not USERS) */
    uint8_t tls_cb[64];     /* RFC 5929 tls-server-end-point digest of server leaf certificate */
    uint8_t tls_cb_len;     /* 32 (SHA-256), 48 (SHA-384), or 64 (SHA-512) */
} auth_conn;

/* Opens USERS in dir. enabled: login is required (A13: no superuser refuses the start, with the message the design
 * gives); writable: admin ops may change USERS (not --read-only or --follow). 0, or a TSDB_ERR_* after a message. */
int auth_init(const char *dir, bool enabled, bool writable, tsdb *db);
bool auth_enabled(void);

/* The cluster's users (S2-1; design-auth.md "The cluster store"): set before auth_init on a --cluster server, whose
 * login then reads the metadata group's copy (set_watch) instead of USERS, which must not exist in its root; logins
 * answer TSDB_ERR_UNAVAILABLE until caught_up() (the restart barrier), and the admin ops propose their change and
 * answer once it committed. The functions are server/cluster.h's (pointers: test_auth links no cluster). */
struct cluster_user_rec;
struct cluster_laggard;
typedef struct auth_group_ops {
    void (*set_watch)(int (*fn)(void *arg, const struct cluster_user_rec *u, uint32_t n, uint64_t applied),
                      void *arg);
    int (*caught_up)(void);
    int (*propose)(int op, const char *name, const void *blob, uint32_t len, uint64_t version, const char *actor,
                   uint64_t actor_version, int wait_ms, uint64_t *index, uint32_t *uid, struct cluster_laggard *lag,
                   uint32_t *nlag);
    /* the read barrier (cluster_user_sync) and how far the watch has the copy's users (cluster_users_through) */
    int (*sync)(int wait_ms, uint64_t *index, struct cluster_laggard *lag, uint32_t *nlag);
    uint64_t (*through)(void);
} auth_group_ops;
void auth_set_group(const auth_group_ops *ops);

/* Optional external credential provider (neutral hook; NULL = disabled, zero overhead).
 * External principals use synthetic uids >= AUTH_EXT_UID_BASE so they never collide with USERS uids.
 * lookup() is called on AUTH_START only for names absent from USERS, and check_fresh() runs before every request of
 * an external connection; providers should perform fast in-memory lookups to preserve A4 login timing and latency.
 * tenant_prefix returned by lookup() is trusted directly (providers must keep grants bounded inside tenant_prefix).
 * External principals authenticate locally on the entry server and receive MOVED rather than forwarding across peers.
 * External principals are non-admin: WHOAMI works, while USER_*, GRANT, and REVOKE ops are refused with DENIED. */
#define AUTH_EXT_UID_BASE 0x80000000u
typedef struct auth_ext_ops {
    /* Look up external principal `name`. Return 0 with an allocated `*out_user` (ownership transferred to auth.c,
     * released via user_release()) when found and active, or non-zero when unknown/inactive.
     * Optional `tenant_prefix` (if non-NULL and tp_cap > 0) may be filled with the principal's tenant prefix. */
    int (*lookup)(void *ctx, const char *name, user **out_user, char *tenant_prefix, size_t tp_cap);
    /* Verify that an already-authenticated external principal (uid, name, batch/generation) is still active.
     * Return 0 if still valid, or TSDB_ERR_AUTH if revoked/expired/rotated. */
    int (*check_fresh)(void *ctx, uint32_t uid, const char *name, uint64_t gen);
    /* Optional callback invoked after authentication AND on_conn_auth succeed (e.g. update last-used timestamp). */
    void (*on_login)(void *ctx, uint32_t uid, const char *name);
    void *ctx;
} auth_ext_ops;
void auth_set_ext(const auth_ext_ops *ops);
/* Invoke ext_ops->on_login once the server accepts the authenticated connection (after on_conn_auth). */
void auth_notify_login(const auth_conn *a);
/* The reload thread: USERS on a one-second tick (A10), and what it changed reaches the connections. */
int auth_start_reload(void);
void auth_shutdown(void);
/* Reads USERS now (the thread's step; tests and the fuzzer call it directly). */
void auth_reload(void);

void auth_conn_init(auth_conn *a);
void auth_conn_set_tls_cb(auth_conn *a, const uint8_t *cb, size_t len);
void auth_conn_free(auth_conn *a);

/* HELLO's reply after the version: u16 flags, u16 n, n x (u8 len, mechanism). Returns its length (out >= 64). */
size_t auth_hello(uint8_t *out);
size_t auth_hello_ex(uint8_t *out, bool tls_plus);
/* The SCRAM steps. 0 and the reply body (u16 len, message) in out, or TSDB_ERR_AUTH / TSDB_ERR_INVALID (the login
 * failed: state AS_FAILED). peer names the client in the log line of a failure. */
int auth_scram_start(auth_conn *a, const uint8_t *p, size_t len, uint8_t *out, size_t cap, size_t *out_len,
                     const char *peer);
int auth_scram_continue(auth_conn *a, const uint8_t *p, size_t len, uint8_t *out, size_t cap, size_t *out_len,
                        const char *peer);

/* Before each request of a logged-in connection: takes the user's new state when it changed (A15). 0, or
 * TSDB_ERR_AUTH when the user was dropped (the connection closes). */
int auth_fresh(auth_conn *a);
/* The op table's checks for a request (who, and the series at W_ID0, W_ID8 or W_NAME3): 0, TSDB_ERR_DENIED,
 * TSDB_ERR_INVALID (too short to hold its series), TSDB_ERR_AUTH (not logged in, or AUTH_* answered elsewhere). */
int auth_check(auth_conn *a, uint8_t op, const uint8_t *p, size_t len);
/* auth_check in two halves, so that a request can be routed between them (a series on another node is answered there):
 * auth_check_login (logged in, the op allowed to this user, the rights on a series named in the request) and
 * auth_check_ids (the rights on the series id at W_ID0 / W_ID8, through its name in this node's volumes). Call
 * auth_check_ids only after auth_check_login returned 0; auth_check is both. */
int auth_check_login(auth_conn *a, uint8_t op, const uint8_t *p, size_t len);
int auth_check_ids(auth_conn *a, uint8_t op, const uint8_t *p, size_t len);
/* The rights on one id / every id of a request (all or nothing, A16): 0 or TSDB_ERR_DENIED. */
int auth_id(auth_conn *a, tsdb_sid id, uint8_t need);
int auth_ids(auth_conn *a, const tsdb_sid *ids, size_t n, uint8_t need);
/* Per-id mask for multi-series reads (QUERY_LATEST, QUERY_MULTI, STATS_SERIES): sets own[i] to ids[i] when
 * allowed or TSDB_SID_NONE when denied, and bit i of denied (cleared first) when denied. */
void auth_ids_mask(auth_conn *a, const tsdb_sid *ids, size_t n, uint8_t need, tsdb_sid *own, uint8_t *denied);
/* The connection may see operator details (volume paths in TOPOLOGY): a superuser, or no login at all (--no-auth). */
bool auth_conn_super(const auth_conn *a);
/* Tenants (docs/design-stats.md section 4): the connection's tenant slot (0: "(none)"; --no-auth: 0), whether it sees
 * every tenant (a superuser, read on `all`, no login), and whether it sees the tenant of this prefix (its own: a prefix that starts with the prefix of one of
 * its admin grants). */
uint16_t auth_tenant(const auth_conn *a);
bool auth_tenants_full(const auth_conn *a);
bool auth_tenant_visible(const auth_conn *a, const char *prefix, size_t len);
/* Checks whether `a` holds `need` covering selector `(sel_kind, pat[0..len))` (D8: lossy rules). */
bool auth_selector_right(const auth_conn *a, uint32_t sel_kind, const char *pat, size_t len, uint8_t need);
/* A forwarded request's owner (S2-2, fwdreq.h): the pseudo-connection runs as user uid of this server's users, logged
 * in, its rights checked here as for a direct request (every check after the login is the same). 0, or TSDB_ERR_DENIED
 * when this server has no such user (the caller has already made sure its users are not behind the entry node's). */
int auth_check_as(auth_conn *a, uint32_t uid);
/* The user a connection is logged in as (0: none, --no-auth), and the applied index of the cluster's users this
 * server's logins read (0: not a cluster server, or no push yet): what a forwarded request's envelope carries. */
uint32_t auth_uid(const auth_conn *a);
bool auth_is_ext(const auth_conn *a);
const char *auth_username(const auth_conn *a);
uint64_t auth_users_applied(void);
/* Whether the connection holds `need` on every series (no per-id checks needed). */
bool auth_all(const auth_conn *a, uint8_t need);
/* Durable change-feed slot authorization (docs/design-cdc.md §3.2, F23):
 * - auth_may_admin_slot: superuser, or R_ADMIN on a prefix matching `slot_name` AND managing `owner` (or owner == self/empty).
 * - auth_may_see_slot: superuser, slot owner, or auth_may_admin_slot. */
bool auth_may_admin_slot(const auth_conn *a, const char *slot_name, const char *owner);
bool auth_may_see_slot(const auth_conn *a, const char *slot_name, const char *owner);

/* The admin ops (USER_*, GRANT, REVOKE, WHOAMI): 0 and a reply body in *out (malloc'd, may be NULL), or a
 * TSDB_ERR_*. USER_LIST answers through emit, chunks of whole entries; its return is emit's or an error. */
int auth_admin(auth_conn *a, uint8_t op, const uint8_t *p, size_t len, uint8_t **out, size_t *out_len);
int auth_user_list(auth_conn *a, int (*emit)(void *ctx, bool last, uint32_t n, const uint8_t *e, size_t len),
                   void *ctx);

/* Test hook: the server's part of the nonce, used as is when set (the RFC 7677 test and the fuzzer replay fixed
 * exchanges). Printable, no ',', under 64 bytes. */
extern const char *auth_test_nonce;
/* Test hooks: the HMACs computed by logins so far; called by auth_reload before it reads USERS (users_mu held). */
extern atomic_uint auth_test_hmacs;
extern void (*auth_test_reload_hook)(void);
/* The bytes the rights maps of all users may hold together (auth_init: a sixteenth of the RAM unless set before),
 * and what they hold. */
extern size_t auth_map_budget;
size_t auth_map_total(void);

#endif
