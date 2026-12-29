/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Server-side TLS, mTLS, SNI and RFC 5929 tls-server-end-point channel binding for tsdbd's client port.
 *
 * Uses OpenSSL memory BIOs (BIO_s_mem) so one implementation works identically on both io_uring and epoll without
 * forcing TLS sockets off the event loop, while plaintext connections pay zero TLS allocation or OpenSSL overhead.
 * Loaded lazily via dlopen (libssl.so.3 / libcrypto.so.3) just like server/plrdma_dl.c loads libibverbs, so one
 * portable tsdbd binary runs on hosts with and without OpenSSL and keeps check-glibc.sh clean.
 */
#ifndef TSDBD_TLS_H
#define TSDBD_TLS_H

#include <stdatomic.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <sys/types.h>

typedef struct tsdb_tls_ctx tsdb_tls_ctx;
typedef struct tsdb_tls_conn tsdb_tls_conn;

enum {
    TSDB_TLS_CLIENT_NONE = 0,
    TSDB_TLS_CLIENT_OPTIONAL = 1,
    TSDB_TLS_CLIENT_REQUIRE = 2,
};

enum {
    TSDB_TLS_MIN_1_2 = 0,
    TSDB_TLS_MIN_1_3 = 1,
};

/* Return codes for tsdb_tls_handshake / tsdb_tls_read / tsdb_tls_write. */
enum {
    TSDB_TLS_OK = 0,
    TSDB_TLS_WANT_READ = -1,
    TSDB_TLS_WANT_WRITE = -2,
    TSDB_TLS_ERR = -3,
};

typedef struct tsdb_tls_sni_spec {
    const char *host; /* exact hostname or wildcard "*.example.com" */
    const char *cert; /* certificate chain PEM path */
    const char *key;  /* private key PEM path */
} tsdb_tls_sni_spec;

typedef struct tsdb_tls_config {
    const char *cert;               /* default server certificate chain PEM (required) */
    const char *key;                /* default server private key PEM (required) */
    const char *ca;                 /* CA bundle PEM for client cert verification (mTLS) */
    int client_auth;                /* TSDB_TLS_CLIENT_* */
    int min_version;                /* TSDB_TLS_MIN_1_2 or TSDB_TLS_MIN_1_3 */
    const tsdb_tls_sni_spec *sni;   /* optional SNI host -> cert:key entries */
    size_t nsni;
} tsdb_tls_config;

typedef struct tsdb_tls_client_config {
    const char *ca;           /* CA bundle PEM (NULL: system default verify paths) */
    const char *cert;         /* client certificate chain PEM for mTLS (optional; paired with key) */
    const char *key;          /* client private key PEM for mTLS (optional; paired with cert) */
    int min_version;          /* TSDB_TLS_MIN_1_2 or TSDB_TLS_MIN_1_3 */
    int insecure_skip_verify; /* nonzero: disable server certificate and hostname verification (testing only) */
} tsdb_tls_client_config;

/* Creates a server TLS context from cfg. Returns NULL and writes an explanation to err on failure. */
tsdb_tls_ctx *tsdb_tls_ctx_new(const tsdb_tls_config *cfg, char *err, size_t errlen);
/* Creates a client TLS context from cfg (used for cluster peer mTLS and tsdb cluster CLI). */
tsdb_tls_ctx *tsdb_tls_client_ctx_new(const tsdb_tls_client_config *cfg, char *err, size_t errlen);
void tsdb_tls_ctx_free(tsdb_tls_ctx *ctx);

/* Per-connection TLS state (event-loop / link thread only). */
tsdb_tls_conn *tsdb_tls_conn_new(tsdb_tls_ctx *ctx);
/* Per-connection client TLS state targeting `host` (DNS name or IP literal, without :port). */
tsdb_tls_conn *tsdb_tls_client_conn_new(tsdb_tls_ctx *ctx, const char *host);
void tsdb_tls_conn_free(tsdb_tls_conn *tc);

/* Extract hostname/IP from "host:port", "[ipv6]:port", or bare "host" into out[0..cap). */
void tsdb_tls_extract_host(const char *addr, char *out, size_t cap);

/* Non-blocking socket helpers with relative millisecond timeout (cluster_admin and peerlink handshakes).
 * stop may be NULL; if *stop != 0, returns -1 with ECANCELED. Returns 0 on success, -1 on error (errno set). */
int tsdb_tls_nb_handshake(tsdb_tls_conn *tc, int fd, int timeout_ms, const _Atomic int *stop);
int tsdb_tls_nb_write_all(tsdb_tls_conn *tc, int fd, const void *buf, size_t n, int timeout_ms,
                          const _Atomic int *stop);
int tsdb_tls_nb_read_all(tsdb_tls_conn *tc, int fd, void *buf, size_t n, int timeout_ms,
                         const _Atomic int *stop);

/* Raw ciphertext receive buffer owned by tc (for recv / io_uring_prep_recv). */
uint8_t *tsdb_tls_enc_in_buf(tsdb_tls_conn *tc, size_t *cap);
/* Feeds n ciphertext bytes just received into tc->enc_in into the TLS read BIO. Returns 0 or -1 on error. */
int tsdb_tls_feed_enc_in(tsdb_tls_conn *tc, size_t n);

/* Pending ciphertext to write to the socket (drained from OpenSSL's write BIO). */
int tsdb_tls_drain_wbio(tsdb_tls_conn *tc);
const uint8_t *tsdb_tls_enc_out_ptr(const tsdb_tls_conn *tc, size_t *len);
void tsdb_tls_enc_out_advance(tsdb_tls_conn *tc, size_t n);
bool tsdb_tls_has_pending_out(const tsdb_tls_conn *tc);

/* Whether OpenSSL has buffered encrypted or decrypted input waiting to be pumped into c->in. */
bool tsdb_tls_has_pending_in(const tsdb_tls_conn *tc);

/* True once the TLS handshake has completed. */
bool tsdb_tls_handshake_done(const tsdb_tls_conn *tc);

/* Advances the TLS server handshake. Returns TSDB_TLS_OK (done), TSDB_TLS_WANT_READ, TSDB_TLS_WANT_WRITE, or TSDB_TLS_ERR. */
int tsdb_tls_handshake(tsdb_tls_conn *tc);

/* Reads up to cap decrypted bytes into dst. Returns >0 bytes read, 0 on clean close_notify (EOF),
 * TSDB_TLS_WANT_READ, TSDB_TLS_WANT_WRITE, or TSDB_TLS_ERR. */
ssize_t tsdb_tls_read(tsdb_tls_conn *tc, uint8_t *dst, size_t cap);

/* Encrypts up to len plaintext bytes into the write BIO. Returns >0 bytes consumed, TSDB_TLS_WANT_READ,
 * TSDB_TLS_WANT_WRITE, or TSDB_TLS_ERR. */
ssize_t tsdb_tls_write(tsdb_tls_conn *tc, const uint8_t *src, size_t len);

/* RFC 5929 tls-server-end-point channel binding digest of the negotiated server leaf certificate.
 * Valid after tsdb_tls_handshake_done(tc) is true. Returns digest length (32, 48, or 64) or 0 if unavailable. */
size_t tsdb_tls_channel_binding(const tsdb_tls_conn *tc, const uint8_t **out);

/* Last OpenSSL error string for diagnostics (event-loop thread). */
void tsdb_tls_last_error(char *buf, size_t cap);

#endif
