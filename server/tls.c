/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Server-side TLS, mTLS, SNI and RFC 5929 channel binding over OpenSSL memory BIOs, loaded lazily via dlopen.
 */
#include "tls.h"

#include <ctype.h>
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#ifndef TSDB_TLS

tsdb_tls_ctx *tsdb_tls_ctx_new(const tsdb_tls_config *cfg, char *err, size_t errlen)
{
    (void)cfg;
    snprintf(err, errlen, "TLS: not in this build (NO_TLS=1, or OpenSSL headers were missing when it was built)");
    errno = ENOSYS;
    return NULL;
}

void tsdb_tls_ctx_free(tsdb_tls_ctx *ctx) { (void)ctx; }
tsdb_tls_conn *tsdb_tls_conn_new(tsdb_tls_ctx *ctx) { (void)ctx; return NULL; }
void tsdb_tls_conn_free(tsdb_tls_conn *tc) { (void)tc; }
uint8_t *tsdb_tls_enc_in_buf(tsdb_tls_conn *tc, size_t *cap) { (void)tc; *cap = 0; return NULL; }
int tsdb_tls_feed_enc_in(tsdb_tls_conn *tc, size_t n) { (void)tc; (void)n; return -1; }
int tsdb_tls_drain_wbio(tsdb_tls_conn *tc) { (void)tc; return -1; }
const uint8_t *tsdb_tls_enc_out_ptr(const tsdb_tls_conn *tc, size_t *len) { (void)tc; *len = 0; return NULL; }
void tsdb_tls_enc_out_advance(tsdb_tls_conn *tc, size_t n) { (void)tc; (void)n; }
bool tsdb_tls_has_pending_out(const tsdb_tls_conn *tc) { (void)tc; return false; }
bool tsdb_tls_has_pending_in(const tsdb_tls_conn *tc) { (void)tc; return false; }
bool tsdb_tls_handshake_done(const tsdb_tls_conn *tc) { (void)tc; return false; }
int tsdb_tls_handshake(tsdb_tls_conn *tc) { (void)tc; return TSDB_TLS_ERR; }
ssize_t tsdb_tls_read(tsdb_tls_conn *tc, uint8_t *dst, size_t cap) { (void)tc; (void)dst; (void)cap; return TSDB_TLS_ERR; }
ssize_t tsdb_tls_write(tsdb_tls_conn *tc, const uint8_t *src, size_t len) { (void)tc; (void)src; (void)len; return TSDB_TLS_ERR; }
size_t tsdb_tls_channel_binding(const tsdb_tls_conn *tc, const uint8_t **out) { (void)tc; *out = NULL; return 0; }
void tsdb_tls_last_error(char *buf, size_t cap) { snprintf(buf, cap, "TLS not built"); }

#else

#include <dlfcn.h>
#include <openssl/bio.h>
#include <openssl/err.h>
#include <openssl/evp.h>
#include <openssl/obj_mac.h>
#include <openssl/objects.h>
#include <openssl/ssl.h>
#include <openssl/x509.h>
#include <pthread.h>

/* All OpenSSL symbols used, loaded via dlsym so tsdbd links neither libssl nor libcrypto. */
static struct {
    /* libssl */
    const SSL_METHOD *(*TLS_server_method)(void);
    SSL_CTX *(*SSL_CTX_new)(const SSL_METHOD *);
    void (*SSL_CTX_free)(SSL_CTX *);
    long (*SSL_CTX_ctrl)(SSL_CTX *, int, long, void *);
    long (*SSL_CTX_callback_ctrl)(SSL_CTX *, int, void (*)(void));
    uint64_t (*SSL_CTX_set_options)(SSL_CTX *, uint64_t);
    int (*SSL_CTX_use_certificate_chain_file)(SSL_CTX *, const char *);
    int (*SSL_CTX_use_PrivateKey_file)(SSL_CTX *, const char *, int);
    int (*SSL_CTX_check_private_key)(const SSL_CTX *);
    void (*SSL_CTX_set_default_passwd_cb)(SSL_CTX *, pem_password_cb *);
    int (*SSL_CTX_load_verify_locations)(SSL_CTX *, const char *, const char *);
    void (*SSL_CTX_set_verify)(SSL_CTX *, int, int (*)(int, X509_STORE_CTX *));
    void (*SSL_CTX_set_client_CA_list)(SSL_CTX *, STACK_OF(X509_NAME) *);
    STACK_OF(X509_NAME) *(*SSL_load_client_CA_file)(const char *);
    int (*SSL_CTX_set_session_id_context)(SSL_CTX *, const unsigned char *, unsigned int);
    X509 *(*SSL_CTX_get0_certificate)(const SSL_CTX *);
    SSL *(*SSL_new)(SSL_CTX *);
    void (*SSL_free)(SSL *);
    void (*SSL_set_bio)(SSL *, BIO *, BIO *);
    void (*SSL_set_accept_state)(SSL *);
    SSL_CTX *(*SSL_set_SSL_CTX)(SSL *, SSL_CTX *);
    SSL_CTX *(*SSL_get_SSL_CTX)(const SSL *);
    const char *(*SSL_get_servername)(const SSL *, const int);
    int (*SSL_get_error)(const SSL *, int);
    int (*SSL_is_init_finished)(const SSL *);
    int (*SSL_do_handshake)(SSL *);
    int (*SSL_read)(SSL *, void *, int);
    int (*SSL_write)(SSL *, const void *, int);
    int (*SSL_pending)(const SSL *);
    /* libcrypto */
    const BIO_METHOD *(*BIO_s_mem)(void);
    BIO *(*BIO_new)(const BIO_METHOD *);
    int (*BIO_free)(BIO *);
    int (*BIO_read)(BIO *, void *, int);
    int (*BIO_write)(BIO *, const void *, int);
    long (*BIO_ctrl)(BIO *, int, long, void *);
    int (*X509_digest)(const X509 *, const EVP_MD *, unsigned char *, unsigned int *);
    int (*X509_get_signature_nid)(const X509 *);
    int (*OBJ_find_sigid_algs)(int, int *, int *);
    const EVP_MD *(*EVP_sha256)(void);
    const EVP_MD *(*EVP_sha384)(void);
    const EVP_MD *(*EVP_sha512)(void);
    unsigned long (*ERR_get_error)(void);
    void (*ERR_error_string_n)(unsigned long, char *, size_t);
} T;

typedef struct sym_entry {
    const char *name;
    size_t off;
} sym_entry;

#define S(f) {#f, offsetof(__typeof__(T), f)}
static const sym_entry ssl_syms[] = {
    S(TLS_server_method), S(SSL_CTX_new), S(SSL_CTX_free), S(SSL_CTX_ctrl), S(SSL_CTX_callback_ctrl),
    S(SSL_CTX_set_options), S(SSL_CTX_use_certificate_chain_file), S(SSL_CTX_use_PrivateKey_file),
    S(SSL_CTX_check_private_key), S(SSL_CTX_set_default_passwd_cb), S(SSL_CTX_load_verify_locations), S(SSL_CTX_set_verify),
    S(SSL_CTX_set_client_CA_list), S(SSL_load_client_CA_file), S(SSL_CTX_set_session_id_context),
    S(SSL_CTX_get0_certificate),
    S(SSL_new), S(SSL_free), S(SSL_set_bio), S(SSL_set_accept_state), S(SSL_set_SSL_CTX), S(SSL_get_SSL_CTX),
    S(SSL_get_servername), S(SSL_get_error), S(SSL_is_init_finished), S(SSL_do_handshake), S(SSL_read), S(SSL_write),
    S(SSL_pending),
};
static const sym_entry crypto_syms[] = {
    S(BIO_s_mem), S(BIO_new), S(BIO_free), S(BIO_read), S(BIO_write), S(BIO_ctrl),
    S(X509_digest), S(X509_get_signature_nid), S(OBJ_find_sigid_algs),
    S(EVP_sha256), S(EVP_sha384), S(EVP_sha512), S(ERR_get_error), S(ERR_error_string_n),
};
#undef S

static pthread_once_t load_once = PTHREAD_ONCE_INIT;
static int loaded;
static char load_err[256];

static void *dlopen_any(const char *const *names, int flags)
{
    for (size_t i = 0; names[i]; i++) {
        void *h = dlopen(names[i], flags);
        if (h)
            return h;
    }
    return NULL;
}

static bool load_table(void *h, const char *libname, const sym_entry *tab, size_t n)
{
    for (size_t i = 0; i < n; i++) {
        void *p = dlsym(h, tab[i].name);
        if (!p) {
            snprintf(load_err, sizeof load_err, "TLS: %s has no symbol %s", libname, tab[i].name);
            return false;
        }
        memcpy((char *)&T + tab[i].off, &p, sizeof p);
    }
    return true;
}

static void load_openssl(void)
{
#ifdef __APPLE__
    static const char *const crypto_names[] = {"libcrypto.3.dylib", "libcrypto.dylib", NULL};
    static const char *const ssl_names[] = {"libssl.3.dylib", "libssl.dylib", NULL};
#else
    static const char *const crypto_names[] = {"libcrypto.so.3", "libcrypto.so.1.1", "libcrypto.so", NULL};
    static const char *const ssl_names[] = {"libssl.so.3", "libssl.so.1.1", "libssl.so", NULL};
#endif
    void *hc = dlopen_any(crypto_names, RTLD_NOW | RTLD_LOCAL);
    if (!hc) {
        snprintf(load_err, sizeof load_err, "TLS: cannot load libcrypto (%s)", dlerror());
        return;
    }
    void *hs = dlopen_any(ssl_names, RTLD_NOW | RTLD_LOCAL);
    if (!hs) {
        snprintf(load_err, sizeof load_err, "TLS: cannot load libssl (%s)", dlerror());
        return;
    }
    if (!load_table(hs, "libssl", ssl_syms, sizeof ssl_syms / sizeof ssl_syms[0]))
        return;
    if (!load_table(hc, "libcrypto", crypto_syms, sizeof crypto_syms / sizeof crypto_syms[0]))
        return;
    loaded = 1;
}

static void fmt_ssl_err(char *buf, size_t cap)
{
    if (!loaded) {
        snprintf(buf, cap, "%s", load_err[0] ? load_err : "OpenSSL not loaded");
        return;
    }
    unsigned long e = T.ERR_get_error();
    if (e == 0) {
        snprintf(buf, cap, "TLS error");
        return;
    }
    T.ERR_error_string_n(e, buf, cap);
    while (T.ERR_get_error() != 0)
        ;
}

void tsdb_tls_last_error(char *buf, size_t cap)
{
    fmt_ssl_err(buf, cap);
}

/* Computes RFC 5929 §4.1 tls-server-end-point digest for cert:
 *   - MD5 or SHA-1 signature hash -> SHA-256
 *   - SHA-256 / SHA-384 / SHA-512 -> that hash
 *   - Signature algorithms without an explicit hash OID (e.g. Ed25519) -> SHA-256. */
static bool compute_cert_cb(X509 *cert, uint8_t out[64], size_t *out_len)
{
    if (!cert)
        return false;
    int sig_nid = T.X509_get_signature_nid(cert);
    int md_nid = NID_undef, pk_nid = NID_undef;
    (void)T.OBJ_find_sigid_algs(sig_nid, &md_nid, &pk_nid);
    const EVP_MD *md;
    if (md_nid == NID_sha384)
        md = T.EVP_sha384();
    else if (md_nid == NID_sha512)
        md = T.EVP_sha512();
    else
        md = T.EVP_sha256();
    unsigned int len = 0;
    if (!md || T.X509_digest(cert, md, out, &len) != 1 || len == 0 || len > 64)
        return false;
    *out_len = (size_t)len;
    return true;
}

typedef struct sni_entry {
    char *host;
    bool wildcard; /* true when host was "*.suffix" (host stores ".suffix") */
    SSL_CTX *ssl_ctx;
    uint8_t cb[64];
    size_t cb_len;
} sni_entry;

struct tsdb_tls_ctx {
    SSL_CTX *def;
    uint8_t def_cb[64];
    size_t def_cb_len;
    sni_entry *sni;
    size_t nsni;
};

static bool host_eq_ci(const char *a, const char *b)
{
    for (; *a && *b; a++, b++)
        if (tolower((unsigned char)*a) != tolower((unsigned char)*b))
            return false;
    return *a == 0 && *b == 0;
}

static bool host_match_wildcard(const char *dot_suffix, const char *name)
{
    /* RFC 6125 single-label wildcard: "*.example.com" matches "a.example.com", not "example.com" or "a.b.example.com". */
    const char *dot = strchr(name, '.');
    if (!dot || dot == name)
        return false;
    return host_eq_ci(dot_suffix, dot);
}

static int sni_callback(SSL *ssl, int *ad, void *arg)
{
    (void)ad;
    tsdb_tls_ctx *ctx = (tsdb_tls_ctx *)arg;
    const char *name = T.SSL_get_servername(ssl, TLSEXT_NAMETYPE_host_name);
    if (!name || !*name)
        return SSL_TLSEXT_ERR_OK;
    /* Exact match takes precedence over wildcard match. */
    for (size_t i = 0; i < ctx->nsni; i++) {
        if (!ctx->sni[i].wildcard && host_eq_ci(ctx->sni[i].host, name)) {
            T.SSL_set_SSL_CTX(ssl, ctx->sni[i].ssl_ctx);
            return SSL_TLSEXT_ERR_OK;
        }
    }
    for (size_t i = 0; i < ctx->nsni; i++) {
        if (ctx->sni[i].wildcard && host_match_wildcard(ctx->sni[i].host, name)) {
            T.SSL_set_SSL_CTX(ssl, ctx->sni[i].ssl_ctx);
            return SSL_TLSEXT_ERR_OK;
        }
    }
    return SSL_TLSEXT_ERR_OK;
}

static int no_passwd_cb(char *buf, int size, int rwflag, void *userdata)
{
    (void)buf;
    (void)size;
    (void)rwflag;
    (void)userdata;
    return 0; /* fail immediately on encrypted private keys instead of prompting on tty */
}

static SSL_CTX *make_ssl_ctx(const char *cert, const char *key, const tsdb_tls_config *cfg,
                             uint8_t cb_out[64], size_t *cb_len_out, char *err, size_t errlen)
{
    const SSL_METHOD *m = T.TLS_server_method();
    SSL_CTX *sc = m ? T.SSL_CTX_new(m) : NULL;
    if (!sc) {
        fmt_ssl_err(err, errlen);
        return NULL;
    }
    long min_v = cfg->min_version == TSDB_TLS_MIN_1_3 ? TLS1_3_VERSION : TLS1_2_VERSION;
    if (T.SSL_CTX_ctrl(sc, SSL_CTRL_SET_MIN_PROTO_VERSION, min_v, NULL) != 1) {
        fmt_ssl_err(err, errlen);
        T.SSL_CTX_free(sc);
        return NULL;
    }
    /* Disable legacy protocols, TLS compression, and TLS 1.2 client-initiated renegotiation. */
    uint64_t opts = SSL_OP_NO_COMPRESSION | SSL_OP_SINGLE_DH_USE | SSL_OP_SINGLE_ECDH_USE;
#ifdef SSL_OP_NO_RENEGOTIATION
    opts |= SSL_OP_NO_RENEGOTIATION;
#endif
    T.SSL_CTX_set_options(sc, opts);
    T.SSL_CTX_set_default_passwd_cb(sc, no_passwd_cb);
    if (T.SSL_CTX_use_certificate_chain_file(sc, cert) != 1) {
        char e[192];
        fmt_ssl_err(e, sizeof e);
        snprintf(err, errlen, "TLS certificate %s: %s", cert, e);
        T.SSL_CTX_free(sc);
        return NULL;
    }
    if (T.SSL_CTX_use_PrivateKey_file(sc, key, SSL_FILETYPE_PEM) != 1) {
        char e[192];
        fmt_ssl_err(e, sizeof e);
        snprintf(err, errlen, "TLS private key %s: %s", key, e);
        T.SSL_CTX_free(sc);
        return NULL;
    }
    if (T.SSL_CTX_check_private_key(sc) != 1) {
        char e[192];
        fmt_ssl_err(e, sizeof e);
        snprintf(err, errlen, "TLS key %s does not match certificate %s: %s", key, cert, e);
        T.SSL_CTX_free(sc);
        return NULL;
    }
    if (cfg->ca && *cfg->ca) {
        if (T.SSL_CTX_load_verify_locations(sc, cfg->ca, NULL) != 1) {
            char e[192];
            fmt_ssl_err(e, sizeof e);
            snprintf(err, errlen, "TLS CA %s: %s", cfg->ca, e);
            T.SSL_CTX_free(sc);
            return NULL;
        }
        STACK_OF(X509_NAME) *cas = T.SSL_load_client_CA_file(cfg->ca);
        if (!cas) {
            char e[192];
            fmt_ssl_err(e, sizeof e);
            snprintf(err, errlen, "TLS CA %s: %s", cfg->ca, e);
            T.SSL_CTX_free(sc);
            return NULL;
        }
        T.SSL_CTX_set_client_CA_list(sc, cas);
    }
    if (cfg->client_auth == TSDB_TLS_CLIENT_REQUIRE)
        T.SSL_CTX_set_verify(sc, SSL_VERIFY_PEER | SSL_VERIFY_FAIL_IF_NO_PEER_CERT, NULL);
    else if (cfg->client_auth == TSDB_TLS_CLIENT_OPTIONAL)
        T.SSL_CTX_set_verify(sc, SSL_VERIFY_PEER, NULL);
    else
        T.SSL_CTX_set_verify(sc, SSL_VERIFY_NONE, NULL);

    X509 *leaf = T.SSL_CTX_get0_certificate(sc);
    if (!compute_cert_cb(leaf, cb_out, cb_len_out)) {
        snprintf(err, errlen, "TLS certificate %s: could not compute channel-binding digest", cert);
        T.SSL_CTX_free(sc);
        return NULL;
    }
    /* OpenSSL requires a session ID context whenever SSL_VERIFY_PEER (mTLS) is active, otherwise TLS 1.3
     * session resumption fails with internal_error. Binding it to the cert digest also isolates SNI contexts. */
    unsigned int sid_len = (unsigned int)(*cb_len_out > 32 ? 32 : *cb_len_out);
    if (T.SSL_CTX_set_session_id_context(sc, cb_out, sid_len) != 1) {
        fmt_ssl_err(err, errlen);
        T.SSL_CTX_free(sc);
        return NULL;
    }
    return sc;
}

tsdb_tls_ctx *tsdb_tls_ctx_new(const tsdb_tls_config *cfg, char *err, size_t errlen)
{
    pthread_once(&load_once, load_openssl);
    if (!loaded) {
        snprintf(err, errlen, "%s", load_err);
        return NULL;
    }
    if (!cfg || !cfg->cert || !*cfg->cert || !cfg->key || !*cfg->key) {
        snprintf(err, errlen, "TLS requires both certificate and private key");
        return NULL;
    }
    tsdb_tls_ctx *ctx = calloc(1, sizeof *ctx);
    if (!ctx) {
        snprintf(err, errlen, "TLS: out of memory");
        return NULL;
    }
    ctx->def = make_ssl_ctx(cfg->cert, cfg->key, cfg, ctx->def_cb, &ctx->def_cb_len, err, errlen);
    if (!ctx->def) {
        free(ctx);
        return NULL;
    }
    if (cfg->nsni > 0) {
        ctx->sni = calloc(cfg->nsni, sizeof *ctx->sni);
        if (!ctx->sni) {
            snprintf(err, errlen, "TLS: out of memory");
            tsdb_tls_ctx_free(ctx);
            return NULL;
        }
        for (size_t i = 0; i < cfg->nsni; i++) {
            const char *h = cfg->sni[i].host;
            bool wc = h[0] == '*' && h[1] == '.' && h[2] != 0;
            ctx->sni[i].host = strdup(wc ? h + 1 : h);
            ctx->sni[i].wildcard = wc;
            if (!ctx->sni[i].host) {
                snprintf(err, errlen, "TLS: out of memory");
                tsdb_tls_ctx_free(ctx);
                return NULL;
            }
            ctx->sni[i].ssl_ctx = make_ssl_ctx(cfg->sni[i].cert, cfg->sni[i].key, cfg,
                                               ctx->sni[i].cb, &ctx->sni[i].cb_len, err, errlen);
            if (!ctx->sni[i].ssl_ctx) {
                ctx->nsni = i + 1;
                tsdb_tls_ctx_free(ctx);
                return NULL;
            }
            ctx->nsni = i + 1;
        }
        /* Register SNI callback on default context (SSL_CTX_set_tlsext_servername_callback/arg). */
        T.SSL_CTX_callback_ctrl(ctx->def, SSL_CTRL_SET_TLSEXT_SERVERNAME_CB, (void (*)(void))sni_callback);
        T.SSL_CTX_ctrl(ctx->def, SSL_CTRL_SET_TLSEXT_SERVERNAME_ARG, 0, ctx);
    }
    return ctx;
}

void tsdb_tls_ctx_free(tsdb_tls_ctx *ctx)
{
    if (!ctx)
        return;
    for (size_t i = 0; i < ctx->nsni; i++) {
        free(ctx->sni[i].host);
        if (ctx->sni[i].ssl_ctx)
            T.SSL_CTX_free(ctx->sni[i].ssl_ctx);
    }
    free(ctx->sni);
    if (ctx->def)
        T.SSL_CTX_free(ctx->def);
    free(ctx);
}

#define TLS_ENC_IN_CAP (16384 + 1024)
#define TLS_ENC_OUT_KEEP (64 << 10)

struct tsdb_tls_conn {
    tsdb_tls_ctx *ctx;
    SSL *ssl;
    BIO *rbio; /* owned by ssl after SSL_set_bio */
    BIO *wbio; /* owned by ssl after SSL_set_bio */
    bool handshake_done;
    uint8_t enc_in[TLS_ENC_IN_CAP];
    uint8_t *enc_out;
    size_t enc_out_len;
    size_t enc_out_cap;
    size_t enc_out_sent;
};

tsdb_tls_conn *tsdb_tls_conn_new(tsdb_tls_ctx *ctx)
{
    if (!ctx || !loaded)
        return NULL;
    tsdb_tls_conn *tc = calloc(1, sizeof *tc);
    if (!tc)
        return NULL;
    tc->ctx = ctx;
    tc->ssl = T.SSL_new(ctx->def);
    tc->rbio = T.BIO_new(T.BIO_s_mem());
    tc->wbio = T.BIO_new(T.BIO_s_mem());
    if (!tc->ssl || !tc->rbio || !tc->wbio) {
        if (tc->rbio)
            T.BIO_free(tc->rbio);
        if (tc->wbio)
            T.BIO_free(tc->wbio);
        if (tc->ssl)
            T.SSL_free(tc->ssl);
        free(tc);
        return NULL;
    }
    /* Empty memory BIO returns -1 with retry flag (SSL_ERROR_WANT_READ) instead of 0 (EOF). */
    T.BIO_ctrl(tc->rbio, BIO_C_SET_BUF_MEM_EOF_RETURN, -1, NULL);
    T.BIO_ctrl(tc->wbio, BIO_C_SET_BUF_MEM_EOF_RETURN, -1, NULL);
    T.SSL_set_bio(tc->ssl, tc->rbio, tc->wbio);
    T.SSL_set_accept_state(tc->ssl);
    return tc;
}

void tsdb_tls_conn_free(tsdb_tls_conn *tc)
{
    if (!tc)
        return;
    if (tc->ssl)
        T.SSL_free(tc->ssl);
    free(tc->enc_out);
    free(tc);
}

uint8_t *tsdb_tls_enc_in_buf(tsdb_tls_conn *tc, size_t *cap)
{
    *cap = sizeof tc->enc_in;
    return tc->enc_in;
}

int tsdb_tls_feed_enc_in(tsdb_tls_conn *tc, size_t n)
{
    if (n == 0)
        return 0;
    size_t off = 0;
    while (off < n) {
        int chunk = (n - off) > (size_t)INT32_MAX ? INT32_MAX : (int)(n - off);
        int w = T.BIO_write(tc->rbio, tc->enc_in + off, chunk);
        if (w <= 0)
            return -1;
        off += (size_t)w;
    }
    return 0;
}

int tsdb_tls_drain_wbio(tsdb_tls_conn *tc)
{
    long pend = T.BIO_ctrl(tc->wbio, BIO_CTRL_PENDING, 0, NULL);
    if (pend <= 0)
        return 0;
    if (tc->enc_out_sent == tc->enc_out_len)
        tc->enc_out_sent = tc->enc_out_len = 0;
    else if (tc->enc_out_sent > 0 && tc->enc_out_cap - tc->enc_out_len < (size_t)pend) {
        size_t rem = tc->enc_out_len - tc->enc_out_sent;
        memmove(tc->enc_out, tc->enc_out + tc->enc_out_sent, rem);
        tc->enc_out_len = rem;
        tc->enc_out_sent = 0;
    }
    size_t need = tc->enc_out_len + (size_t)pend;
    if (need > tc->enc_out_cap) {
        size_t cap = tc->enc_out_cap ? tc->enc_out_cap : 16384;
        while (cap < need) {
            if (cap > SIZE_MAX / 2)
                return -1;
            cap *= 2;
        }
        uint8_t *p = realloc(tc->enc_out, cap);
        if (!p)
            return -1;
        tc->enc_out = p;
        tc->enc_out_cap = cap;
    }
    while (pend > 0) {
        int chunk = pend > INT32_MAX ? INT32_MAX : (int)pend;
        int r = T.BIO_read(tc->wbio, tc->enc_out + tc->enc_out_len, chunk);
        if (r <= 0)
            break;
        tc->enc_out_len += (size_t)r;
        pend -= r;
    }
    return 0;
}

const uint8_t *tsdb_tls_enc_out_ptr(const tsdb_tls_conn *tc, size_t *len)
{
    *len = tc->enc_out_len - tc->enc_out_sent;
    return tc->enc_out + tc->enc_out_sent;
}

void tsdb_tls_enc_out_advance(tsdb_tls_conn *tc, size_t n)
{
    tc->enc_out_sent += n;
    if (tc->enc_out_sent >= tc->enc_out_len) {
        tc->enc_out_sent = tc->enc_out_len = 0;
        if (tc->enc_out_cap > TLS_ENC_OUT_KEEP) {
            free(tc->enc_out);
            tc->enc_out = NULL;
            tc->enc_out_cap = 0;
        }
    }
}

bool tsdb_tls_has_pending_out(const tsdb_tls_conn *tc)
{
    if (tc->enc_out_sent < tc->enc_out_len)
        return true;
    return T.BIO_ctrl(tc->wbio, BIO_CTRL_PENDING, 0, NULL) > 0;
}

bool tsdb_tls_has_pending_in(const tsdb_tls_conn *tc)
{
    return T.SSL_pending(tc->ssl) > 0 || T.BIO_ctrl(tc->rbio, BIO_CTRL_PENDING, 0, NULL) > 0;
}

bool tsdb_tls_handshake_done(const tsdb_tls_conn *tc)
{
    return tc->handshake_done;
}

int tsdb_tls_handshake(tsdb_tls_conn *tc)
{
    if (tc->handshake_done)
        return TSDB_TLS_OK;
    while (T.ERR_get_error() != 0)
        ;
    int r = T.SSL_do_handshake(tc->ssl);
    if (r == 1 || T.SSL_is_init_finished(tc->ssl)) {
        tc->handshake_done = true;
        return TSDB_TLS_OK;
    }
    int err = T.SSL_get_error(tc->ssl, r);
    if (err == SSL_ERROR_WANT_READ)
        return TSDB_TLS_WANT_READ;
    if (err == SSL_ERROR_WANT_WRITE)
        return TSDB_TLS_WANT_WRITE;
    return TSDB_TLS_ERR;
}

ssize_t tsdb_tls_read(tsdb_tls_conn *tc, uint8_t *dst, size_t cap)
{
    if (cap == 0)
        return TSDB_TLS_WANT_READ;
    while (T.ERR_get_error() != 0)
        ;
    int chunk = cap > (size_t)INT32_MAX ? INT32_MAX : (int)cap;
    int r = T.SSL_read(tc->ssl, dst, chunk);
    if (r > 0)
        return (ssize_t)r;
    int err = T.SSL_get_error(tc->ssl, r);
    if (err == SSL_ERROR_ZERO_RETURN)
        return 0; /* clean TLS close_notify */
    if (err == SSL_ERROR_WANT_READ)
        return TSDB_TLS_WANT_READ;
    if (err == SSL_ERROR_WANT_WRITE)
        return TSDB_TLS_WANT_WRITE;
    return TSDB_TLS_ERR;
}

ssize_t tsdb_tls_write(tsdb_tls_conn *tc, const uint8_t *src, size_t len)
{
    if (len == 0)
        return 0;
    while (T.ERR_get_error() != 0)
        ;
    int chunk = len > (size_t)INT32_MAX ? INT32_MAX : (int)len;
    int r = T.SSL_write(tc->ssl, src, chunk);
    if (r > 0)
        return (ssize_t)r;
    int err = T.SSL_get_error(tc->ssl, r);
    if (err == SSL_ERROR_WANT_READ)
        return TSDB_TLS_WANT_READ;
    if (err == SSL_ERROR_WANT_WRITE)
        return TSDB_TLS_WANT_WRITE;
    return TSDB_TLS_ERR;
}

size_t tsdb_tls_channel_binding(const tsdb_tls_conn *tc, const uint8_t **out)
{
    if (!tc || !tc->handshake_done) {
        *out = NULL;
        return 0;
    }
    SSL_CTX *active = T.SSL_get_SSL_CTX(tc->ssl);
    for (size_t i = 0; i < tc->ctx->nsni; i++) {
        if (tc->ctx->sni[i].ssl_ctx == active) {
            *out = tc->ctx->sni[i].cb;
            return tc->ctx->sni[i].cb_len;
        }
    }
    *out = tc->ctx->def_cb;
    return tc->ctx->def_cb_len;
}

#endif
