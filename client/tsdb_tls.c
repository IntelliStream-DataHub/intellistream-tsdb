/* SPDX-License-Identifier: Apache-2.0 */
/*
 * Client-side TLS, mTLS, SNI, hostname/IP verification, and RFC 5929 channel binding via dlopen'd OpenSSL.
 */
#define _GNU_SOURCE
#include "tsdb_tls.h"
#include "tsdb.h"

#include <arpa/inet.h>
#include <errno.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>

#ifdef __APPLE__
#ifndef MSG_NOSIGNAL
#define MSG_NOSIGNAL 0
#endif
#endif

#ifndef TSDB_TLS

int tsdbc_tls_connect(int fd, const char *host, const tsdbc_tls_cfg *cfg, tsdbc_tls **out, char *err, size_t errlen)
{
    (void)fd;
    (void)host;
    (void)cfg;
    *out = NULL;
    if (err && errlen)
        snprintf(err, errlen, "TLS: not in this build (NO_TLS=1, or OpenSSL headers were missing at build time)");
    return TSDB_ERR_INVALID;
}

void tsdbc_tls_close(tsdbc_tls *t) { (void)t; }
ssize_t tsdbc_tls_read(tsdbc_tls *t, void *dst, size_t n) { (void)t; (void)dst; (void)n; errno = ENOSYS; return -1; }
ssize_t tsdbc_tls_writev(tsdbc_tls *t, const struct iovec *iov, int n) { (void)t; (void)iov; (void)n; errno = ENOSYS; return -1; }
size_t tsdbc_tls_channel_binding(const tsdbc_tls *t, const uint8_t **out) { (void)t; *out = NULL; return 0; }

#else

#include <dlfcn.h>
#include <openssl/bio.h>
#include <openssl/err.h>
#include <openssl/evp.h>
#include <openssl/obj_mac.h>
#include <openssl/objects.h>
#include <openssl/ssl.h>
#include <openssl/x509.h>
#include <openssl/x509v3.h>
#include <pthread.h>

static struct {
    const SSL_METHOD *(*TLS_client_method)(void);
    SSL_CTX *(*SSL_CTX_new)(const SSL_METHOD *);
    void (*SSL_CTX_free)(SSL_CTX *);
    long (*SSL_CTX_ctrl)(SSL_CTX *, int, long, void *);
    uint64_t (*SSL_CTX_set_options)(SSL_CTX *, uint64_t);
    int (*SSL_CTX_load_verify_locations)(SSL_CTX *, const char *, const char *);
    int (*SSL_CTX_set_default_verify_paths)(SSL_CTX *);
    void (*SSL_CTX_set_verify)(SSL_CTX *, int, int (*)(int, X509_STORE_CTX *));
    int (*SSL_CTX_use_certificate_chain_file)(SSL_CTX *, const char *);
    int (*SSL_CTX_use_PrivateKey_file)(SSL_CTX *, const char *, int);
    int (*SSL_CTX_check_private_key)(const SSL_CTX *);
    void (*SSL_CTX_set_default_passwd_cb)(SSL_CTX *, pem_password_cb *);
    SSL *(*SSL_new)(SSL_CTX *);
    void (*SSL_free)(SSL *);
    void (*SSL_set_bio)(SSL *, BIO *, BIO *);
    void (*SSL_set_connect_state)(SSL *);
    long (*SSL_ctrl)(SSL *, int, long, void *);
    int (*SSL_set1_host)(SSL *, const char *);
    void (*SSL_set_hostflags)(SSL *, unsigned int);
    X509_VERIFY_PARAM *(*SSL_get0_param)(SSL *);
    int (*SSL_do_handshake)(SSL *);
    int (*SSL_read)(SSL *, void *, int);
    int (*SSL_write)(SSL *, const void *, int);
    int (*SSL_shutdown)(SSL *);
    int (*SSL_get_error)(const SSL *, int);
    X509 *(*SSL_get_peer_cert)(const SSL *); /* OpenSSL 3: SSL_get1_peer_certificate, 1.1: SSL_get_peer_certificate */

    const BIO_METHOD *(*BIO_s_mem)(void);
    BIO *(*BIO_new)(const BIO_METHOD *);
    int (*BIO_free)(BIO *);
    int (*BIO_read)(BIO *, void *, int);
    int (*BIO_write)(BIO *, const void *, int);
    long (*BIO_ctrl)(BIO *, int, long, void *);
    int (*X509_VERIFY_PARAM_set1_ip_asc)(X509_VERIFY_PARAM *, const char *);
    void (*X509_free)(X509 *);
    int (*X509_digest)(const X509 *, const EVP_MD *, unsigned char *, unsigned int *);
    int (*X509_get_signature_nid)(const X509 *);
    int (*OBJ_find_sigid_algs)(int, int *, int *);
    const EVP_MD *(*EVP_sha256)(void);
    const EVP_MD *(*EVP_sha384)(void);
    const EVP_MD *(*EVP_sha512)(void);
    unsigned long (*ERR_get_error)(void);
    void (*ERR_error_string_n)(unsigned long, char *, size_t);
    void (*ERR_clear_error)(void);
} C;

typedef struct {
    const char *name;
    size_t off;
} csym;

#define CS(f) {#f, offsetof(__typeof__(C), f)}
static const csym c_ssl_syms[] = {
    CS(TLS_client_method), CS(SSL_CTX_new), CS(SSL_CTX_free), CS(SSL_CTX_ctrl), CS(SSL_CTX_set_options),
    CS(SSL_CTX_load_verify_locations), CS(SSL_CTX_set_default_verify_paths), CS(SSL_CTX_set_verify),
    CS(SSL_CTX_use_certificate_chain_file), CS(SSL_CTX_use_PrivateKey_file), CS(SSL_CTX_check_private_key),
    CS(SSL_CTX_set_default_passwd_cb),
    CS(SSL_new), CS(SSL_free), CS(SSL_set_bio), CS(SSL_set_connect_state), CS(SSL_ctrl),
    CS(SSL_set1_host), CS(SSL_set_hostflags), CS(SSL_get0_param), CS(SSL_do_handshake), CS(SSL_read), CS(SSL_write),
    CS(SSL_shutdown), CS(SSL_get_error),
};
static const csym c_crypto_syms[] = {
    CS(BIO_s_mem), CS(BIO_new), CS(BIO_free), CS(BIO_read), CS(BIO_write), CS(BIO_ctrl),
    CS(X509_VERIFY_PARAM_set1_ip_asc), CS(X509_free), CS(X509_digest), CS(X509_get_signature_nid),
    CS(OBJ_find_sigid_algs), CS(EVP_sha256), CS(EVP_sha384), CS(EVP_sha512),
    CS(ERR_get_error), CS(ERR_error_string_n), CS(ERR_clear_error),
};
#undef CS

static pthread_once_t c_tls_once = PTHREAD_ONCE_INIT;
static int c_tls_ready;
static char c_tls_err[256];

static bool load_syms(void *h, const csym *list, size_t n, const char *lib)
{
    for (size_t i = 0; i < n; i++) {
        void *p = dlsym(h, list[i].name);
        if (!p) {
            snprintf(c_tls_err, sizeof c_tls_err, "TLS: %s is missing symbol %s", lib, list[i].name);
            return false;
        }
        memcpy((char *)&C + list[i].off, &p, sizeof p);
    }
    return true;
}

static void c_tls_load(void)
{
    /* Load libssl and its matching libcrypto major version together (never mixing OpenSSL 3.x with 1.1.x). */
#ifdef __APPLE__
    static const char *const pairs[][2] = {
        {"libssl.3.dylib", "libcrypto.3.dylib"},
        {"libssl.1.1.dylib", "libcrypto.1.1.dylib"},
        {"libssl.dylib", "libcrypto.dylib"},
    };
#else
    static const char *const pairs[][2] = {
        {"libssl.so.3", "libcrypto.so.3"},
        {"libssl.so.1.1", "libcrypto.so.1.1"},
        {"libssl.so", "libcrypto.so"},
    };
#endif
    void *hs = NULL, *hc = NULL;
    for (size_t i = 0; i < sizeof pairs / sizeof pairs[0]; i++) {
        hs = dlopen(pairs[i][0], RTLD_NOW | RTLD_LOCAL);
        if (!hs)
            continue;
        /* Prefer resolving crypto symbols through libssl's own DT_NEEDED dependency; fall back to matching soname. */
        if (dlsym(hs, "BIO_s_mem") != NULL) {
            hc = hs;
            break;
        }
        hc = dlopen(pairs[i][1], RTLD_NOW | RTLD_LOCAL);
        if (hc)
            break;
        dlclose(hs);
        hs = NULL;
    }
    if (!hs || !hc) {
        snprintf(c_tls_err, sizeof c_tls_err, "TLS: cannot load matching OpenSSL libssl/libcrypto (3.x or 1.1)");
        return;
    }
    if (!load_syms(hc, c_crypto_syms, sizeof c_crypto_syms / sizeof c_crypto_syms[0], "libcrypto") ||
        !load_syms(hs, c_ssl_syms, sizeof c_ssl_syms / sizeof c_ssl_syms[0], "libssl"))
        return;
    void *p = dlsym(hs, "SSL_get1_peer_certificate");
    if (!p)
        p = dlsym(hs, "SSL_get_peer_certificate");
    if (!p) {
        snprintf(c_tls_err, sizeof c_tls_err, "TLS: libssl is missing SSL_get1_peer_certificate");
        return;
    }
    memcpy(&C.SSL_get_peer_cert, &p, sizeof p);
    c_tls_ready = 1;
}

static void fmt_ssl_err(char *buf, size_t cap, const char *pfx)
{
    if (!buf || !cap)
        return;
    unsigned long e = C.ERR_get_error();
    if (e) {
        char tmp[192];
        C.ERR_error_string_n(e, tmp, sizeof tmp);
        snprintf(buf, cap, "%s: %s", pfx, tmp);
    } else {
        snprintf(buf, cap, "%s", pfx);
    }
}

static int no_passwd_cb(char *buf, int size, int rwflag, void *u)
{
    (void)buf;
    (void)size;
    (void)rwflag;
    (void)u;
    return 0;
}

static bool is_ip_literal(const char *host, char *clean, size_t cap)
{
    if (!host || !*host)
        return false;
    struct in_addr a4;
    struct in6_addr a6;
    if (inet_pton(AF_INET, host, &a4) == 1 || inet_pton(AF_INET6, host, &a6) == 1) {
        if (clean && cap)
            snprintf(clean, cap, "%s", host);
        return true;
    }
    /* Scoped IPv6 link-local literal (e.g. "fe80::1%eth0"): strip %zone before IP verification. */
    const char *pct = strchr(host, '%');
    if (pct && pct > host) {
        size_t len = (size_t)(pct - host);
        if (len < INET6_ADDRSTRLEN) {
            char bare[INET6_ADDRSTRLEN];
            memcpy(bare, host, len);
            bare[len] = '\0';
            if (inet_pton(AF_INET6, bare, &a6) == 1) {
                if (clean && cap)
                    snprintf(clean, cap, "%s", bare);
                return true;
            }
        }
    }
    return false;
}

struct tsdbc_tls {
    int fd;
    SSL_CTX *ctx;
    SSL *ssl;
    BIO *rbio;
    BIO *wbio;
    bool handshaked;
    bool fatal;
    uint8_t cb[64];
    size_t cb_len;
    uint8_t io_buf[32768];
    uint8_t coal[16384];
};

static int flush_wbio_flags(tsdbc_tls *t, int extra_flags)
{
    for (;;) {
        long avail = C.BIO_ctrl(t->wbio, BIO_CTRL_PENDING, 0, NULL);
        if (avail <= 0)
            return 0;
        int want = avail < (long)sizeof t->io_buf ? (int)avail : (int)sizeof t->io_buf;
        int got = C.BIO_read(t->wbio, t->io_buf, want);
        if (got <= 0)
            return 0;
        size_t off = 0;
        while (off < (size_t)got) {
            ssize_t w = send(t->fd, t->io_buf + off, (size_t)got - off, MSG_NOSIGNAL | extra_flags);
            if (w < 0) {
                if (errno == EINTR)
                    continue;
                return -1;
            }
            if (w == 0) {
                errno = EPIPE;
                return -1;
            }
            off += (size_t)w;
        }
    }
}

static int flush_wbio(tsdbc_tls *t) { return flush_wbio_flags(t, 0); }

static int feed_rbio(tsdbc_tls *t)
{
    for (;;) {
        ssize_t r = recv(t->fd, t->io_buf, sizeof t->io_buf, 0);
        if (r > 0) {
            int w = C.BIO_write(t->rbio, t->io_buf, (int)r);
            if (w != (int)r) {
                errno = ENOMEM;
                return -1;
            }
            return 1;
        }
        if (r == 0)
            return 0;
        if (errno == EINTR)
            continue;
        return -1;
    }
}

static void compute_cb(tsdbc_tls *t, X509 *cert)
{
    t->cb_len = 0;
    if (!cert)
        return;
    int sig_nid = C.X509_get_signature_nid(cert);
    int hash_nid = NID_undef;
    if (sig_nid != NID_undef)
        (void)C.OBJ_find_sigid_algs(sig_nid, &hash_nid, NULL);
    /* RFC 5929 §4.1: MD5 and SHA-1 map to SHA-256; SHA-384 and SHA-512 keep their own; unknown defaults to SHA-256. */
    const EVP_MD *md = C.EVP_sha256();
    if (hash_nid == NID_sha384)
        md = C.EVP_sha384();
    else if (hash_nid == NID_sha512)
        md = C.EVP_sha512();
    unsigned int len = 0;
    if (md && C.X509_digest(cert, md, t->cb, &len) == 1 && len <= sizeof t->cb)
        t->cb_len = len;
}

int tsdbc_tls_connect(int fd, const char *host, const tsdbc_tls_cfg *cfg, tsdbc_tls **out, char *err, size_t errlen)
{
    *out = NULL;
    pthread_once(&c_tls_once, c_tls_load);
    if (!c_tls_ready) {
        if (err && errlen)
            snprintf(err, errlen, "%s", c_tls_err);
        return TSDB_ERR_INVALID;
    }
    if ((cfg->cert != NULL) != (cfg->key != NULL)) {
        if (err && errlen)
            snprintf(err, errlen, "TLS: tls_cert and tls_key must be given together");
        return TSDB_ERR_INVALID;
    }
    if (cfg->min_version != 0 && cfg->min_version != 1) {
        if (err && errlen)
            snprintf(err, errlen, "TLS: invalid min_version %d", cfg->min_version);
        return TSDB_ERR_INVALID;
    }
    C.ERR_clear_error();
    tsdbc_tls *t = calloc(1, sizeof *t);
    if (!t)
        return TSDB_ERR_NOMEM;
    t->fd = fd;
    t->ctx = C.SSL_CTX_new(C.TLS_client_method());
    if (!t->ctx) {
        fmt_ssl_err(err, errlen, "TLS: SSL_CTX_new failed");
        tsdbc_tls_close(t);
        return TSDB_ERR_IO;
    }
    C.SSL_CTX_set_options(t->ctx, SSL_OP_NO_SSLv2 | SSL_OP_NO_SSLv3 | SSL_OP_NO_TLSv1 | SSL_OP_NO_TLSv1_1 |
                                      SSL_OP_NO_COMPRESSION);
    long minv = cfg->min_version == 1 ? TLS1_3_VERSION : TLS1_2_VERSION;
    if (C.SSL_CTX_ctrl(t->ctx, SSL_CTRL_SET_MIN_PROTO_VERSION, minv, NULL) != 1) {
        fmt_ssl_err(err, errlen, "TLS: failed to set minimum TLS version");
        tsdbc_tls_close(t);
        return TSDB_ERR_INVALID;
    }
    C.SSL_CTX_set_default_passwd_cb(t->ctx, no_passwd_cb);
    if (cfg->ca && *cfg->ca) {
        if (C.SSL_CTX_load_verify_locations(t->ctx, cfg->ca, NULL) != 1) {
            fmt_ssl_err(err, errlen, "TLS: failed to load CA bundle");
            tsdbc_tls_close(t);
            return TSDB_ERR_INVALID;
        }
    } else if (!cfg->insecure_skip_verify) {
        (void)C.SSL_CTX_set_default_verify_paths(t->ctx);
    }
    if (cfg->cert && *cfg->cert) {
        if (C.SSL_CTX_use_certificate_chain_file(t->ctx, cfg->cert) != 1) {
            fmt_ssl_err(err, errlen, "TLS: failed to load client certificate");
            tsdbc_tls_close(t);
            return TSDB_ERR_INVALID;
        }
        if (C.SSL_CTX_use_PrivateKey_file(t->ctx, cfg->key, SSL_FILETYPE_PEM) != 1) {
            fmt_ssl_err(err, errlen, "TLS: failed to load client private key");
            tsdbc_tls_close(t);
            return TSDB_ERR_INVALID;
        }
        if (C.SSL_CTX_check_private_key(t->ctx) != 1) {
            fmt_ssl_err(err, errlen, "TLS: client certificate and private key do not match");
            tsdbc_tls_close(t);
            return TSDB_ERR_INVALID;
        }
    }
    C.SSL_CTX_set_verify(t->ctx, cfg->insecure_skip_verify ? SSL_VERIFY_NONE : SSL_VERIFY_PEER, NULL);

    t->ssl = C.SSL_new(t->ctx);
    t->rbio = C.BIO_new(C.BIO_s_mem());
    t->wbio = C.BIO_new(C.BIO_s_mem());
    if (!t->ssl || !t->rbio || !t->wbio) {
        if (t->rbio)
            C.BIO_free(t->rbio);
        if (t->wbio)
            C.BIO_free(t->wbio);
        t->rbio = NULL;
        t->wbio = NULL;
        if (err && errlen)
            snprintf(err, errlen, "TLS: out of memory");
        tsdbc_tls_close(t);
        return TSDB_ERR_NOMEM;
    }
    C.SSL_set_bio(t->ssl, t->rbio, t->wbio); /* ssl takes ownership of rbio/wbio */
    C.SSL_set_connect_state(t->ssl);

    const char *target = (cfg->sni && *cfg->sni) ? cfg->sni : host;
    if (!target || !*target) {
        if (!cfg->insecure_skip_verify) {
            if (err && errlen)
                snprintf(err, errlen, "TLS: hostname or tls_sni is required when certificate verification is enabled");
            tsdbc_tls_close(t);
            return TSDB_ERR_INVALID;
        }
    } else {
        char ip_bare[INET6_ADDRSTRLEN];
        bool is_ip = is_ip_literal(target, ip_bare, sizeof ip_bare);
        if (!is_ip) {
            if (C.SSL_ctrl(t->ssl, SSL_CTRL_SET_TLSEXT_HOSTNAME, TLSEXT_NAMETYPE_host_name, (void *)target) != 1) {
                fmt_ssl_err(err, errlen, "TLS: invalid SNI hostname");
                tsdbc_tls_close(t);
                return TSDB_ERR_INVALID;
            }
        }
        if (!cfg->insecure_skip_verify) {
            int ok;
            if (is_ip) {
                ok = C.X509_VERIFY_PARAM_set1_ip_asc(C.SSL_get0_param(t->ssl), ip_bare);
            } else {
                C.SSL_set_hostflags(t->ssl, X509_CHECK_FLAG_NO_PARTIAL_WILDCARDS);
                ok = C.SSL_set1_host(t->ssl, target);
            }
            if (ok != 1) {
                fmt_ssl_err(err, errlen, "TLS: invalid verification hostname/IP");
                tsdbc_tls_close(t);
                return TSDB_ERR_INVALID;
            }
        }
    }

    for (;;) {
        C.ERR_clear_error();
        int r = C.SSL_do_handshake(t->ssl);
        int e = r == 1 ? SSL_ERROR_NONE : C.SSL_get_error(t->ssl, r);
        if (flush_wbio(t) != 0) {
            if (err && errlen)
                snprintf(err, errlen, "TLS: network error during handshake");
            tsdbc_tls_close(t);
            return TSDB_ERR_IO;
        }
        if (r == 1)
            break;
        if (e == SSL_ERROR_WANT_READ) {
            int fr = feed_rbio(t);
            if (fr <= 0) {
                if (err && errlen)
                    snprintf(err, errlen, "TLS: peer closed connection or timed out during handshake");
                tsdbc_tls_close(t);
                return TSDB_ERR_IO;
            }
            continue;
        }
        if (e == SSL_ERROR_WANT_WRITE)
            continue;
        fmt_ssl_err(err, errlen, "TLS: handshake failed");
        tsdbc_tls_close(t);
        return TSDB_ERR_IO;
    }

    t->handshaked = true;
    X509 *peer = C.SSL_get_peer_cert(t->ssl);
    if (peer) {
        compute_cb(t, peer);
        C.X509_free(peer);
    }
    *out = t;
    return 0;
}

void tsdbc_tls_close(tsdbc_tls *t)
{
    if (!t)
        return;
    if (t->ssl) {
        /* Best-effort non-blocking close_notify only when the session is healthy: never block tsdbc_close(). */
        if (t->handshaked && !t->fatal) {
            C.ERR_clear_error();
            (void)C.SSL_shutdown(t->ssl);
            (void)flush_wbio_flags(t, MSG_DONTWAIT);
        }
        C.SSL_free(t->ssl);
    }
    if (t->ctx)
        C.SSL_CTX_free(t->ctx);
    free(t);
}

ssize_t tsdbc_tls_read(tsdbc_tls *t, void *dst, size_t n)
{
    if (!t || !t->ssl || n == 0)
        return 0;
    if (t->fatal) {
        errno = EPROTO;
        return -1;
    }
    int want = n > (size_t)INT32_MAX ? INT32_MAX : (int)n;
    for (;;) {
        C.ERR_clear_error();
        int r = C.SSL_read(t->ssl, dst, want);
        int e = r > 0 ? SSL_ERROR_NONE : C.SSL_get_error(t->ssl, r);
        if (flush_wbio(t) != 0) {
            int err = errno;
            t->fatal = true;
            errno = (err && err != EINTR) ? err : EIO;
            return -1;
        }
        if (r > 0)
            return r;
        if (e == SSL_ERROR_ZERO_RETURN)
            return 0;
        if (e == SSL_ERROR_WANT_READ) {
            int fr = feed_rbio(t);
            if (fr < 0) {
                int err = errno;
                t->fatal = true;
                errno = (err && err != EINTR) ? err : EIO;
                return -1;
            }
            if (fr == 0) {
                t->fatal = true;
                return 0;
            }
            continue;
        }
        if (e == SSL_ERROR_WANT_WRITE)
            continue;
        t->fatal = true;
        errno = EPROTO;
        return -1;
    }
}

static ssize_t tls_write_buf(tsdbc_tls *t, const uint8_t *p, size_t len)
{
    if (t->fatal) {
        errno = EPROTO;
        return -1;
    }
    size_t sent = 0;
    while (sent < len) {
        size_t rem = len - sent;
        int chunk = rem > 65536 ? 65536 : (int)rem;
        C.ERR_clear_error();
        int w = C.SSL_write(t->ssl, p + sent, chunk);
        int e = w > 0 ? SSL_ERROR_NONE : C.SSL_get_error(t->ssl, w);
        if (flush_wbio(t) != 0) {
            int err = errno;
            t->fatal = true;
            errno = (err && err != EINTR) ? err : EIO;
            return -1;
        }
        if (w > 0) {
            sent += (size_t)w;
            continue;
        }
        if (e == SSL_ERROR_WANT_WRITE)
            continue;
        if (e == SSL_ERROR_WANT_READ) {
            int fr = feed_rbio(t);
            if (fr <= 0) {
                int err = errno;
                t->fatal = true;
                errno = (fr < 0 && err && err != EINTR) ? err : EPIPE;
                return -1;
            }
            continue;
        }
        t->fatal = true;
        errno = EPROTO;
        return -1;
    }
    return (ssize_t)sent;
}

ssize_t tsdbc_tls_writev(tsdbc_tls *t, const struct iovec *iov, int n)
{
    if (!t || !t->ssl) {
        errno = EINVAL;
        return -1;
    }
    size_t total = 0;
    size_t clen = 0;
    for (int i = 0; i < n; i++) {
        const uint8_t *p = iov[i].iov_base;
        size_t len = iov[i].iov_len;
        if (!len)
            continue;
        if (clen + len <= sizeof t->coal) {
            memcpy(t->coal + clen, p, len);
            clen += len;
            continue;
        }
        if (clen) {
            if (tls_write_buf(t, t->coal, clen) < 0)
                return -1;
            total += clen;
            clen = 0;
        }
        if (len <= sizeof t->coal) {
            memcpy(t->coal, p, len);
            clen = len;
        } else {
            if (tls_write_buf(t, p, len) < 0)
                return -1;
            total += len;
        }
    }
    if (clen) {
        if (tls_write_buf(t, t->coal, clen) < 0)
            return -1;
        total += clen;
    }
    return (ssize_t)total;
}

size_t tsdbc_tls_channel_binding(const tsdbc_tls *t, const uint8_t **out)
{
    if (!t || !t->cb_len) {
        if (out)
            *out = NULL;
        return 0;
    }
    if (out)
        *out = t->cb;
    return t->cb_len;
}

#endif
