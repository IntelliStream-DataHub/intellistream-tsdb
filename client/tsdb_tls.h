/* SPDX-License-Identifier: Apache-2.0 */
/*
 * Client-side TLS, mTLS, SNI, hostname/IP verification, and RFC 5929 tls-server-end-point channel binding
 * for libtsdbclient (blocking sockets with SO_RCVTIMEO / SO_SNDTIMEO).
 *
 * Loads OpenSSL (libssl.so.3 / libcrypto.so.3, with 1.1 fallback) lazily via dlopen so portable binaries
 * have no hard linkage to libssl/libcrypto, and drives OpenSSL through memory BIOs so all socket writes
 * use MSG_NOSIGNAL (never raising SIGPIPE in host applications).
 */
#ifndef TSDB_CLIENT_TLS_H
#define TSDB_CLIENT_TLS_H

#include <stddef.h>
#include <stdint.h>
#include <sys/types.h>
#include <sys/uio.h>

typedef struct tsdbc_tls tsdbc_tls;

typedef struct tsdbc_tls_cfg {
    const char *ca;
    const char *cert;
    const char *key;
    const char *sni;
    int min_version;          /* 0: TLS 1.2, 1: TLS 1.3 */
    int insecure_skip_verify; /* 1: disable server cert & hostname verification (testing only) */
} tsdbc_tls_cfg;

/* Runs the TLS client handshake on connected blocking socket fd. Returns 0 on success, TSDB_ERR_INVALID
 * on bad configuration or missing OpenSSL, TSDB_ERR_IO on handshake/verification/network failure. */
int tsdbc_tls_connect(int fd, const char *host, const tsdbc_tls_cfg *cfg, tsdbc_tls **out, char *err, size_t errlen);
void tsdbc_tls_close(tsdbc_tls *t);

/* Blocking TLS read/write matching recv/sendmsg semantics (returns >0 bytes, 0 on clean EOF, -1 on error). */
ssize_t tsdbc_tls_read(tsdbc_tls *t, void *dst, size_t n);
ssize_t tsdbc_tls_writev(tsdbc_tls *t, const struct iovec *iov, int n);

/* RFC 5929 tls-server-end-point digest of the verified server leaf certificate (32, 48, or 64 bytes; 0 if none). */
size_t tsdbc_tls_channel_binding(const tsdbc_tls *t, const uint8_t **out);

#endif
