// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.KeyStore;
import java.security.PrivateKey;
import java.security.SecureRandom;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.security.spec.PKCS8EncodedKeySpec;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collection;
import java.util.List;
import java.util.Objects;

import javax.net.ssl.KeyManager;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManager;
import javax.net.ssl.TrustManagerFactory;
import javax.net.ssl.X509TrustManager;

/**
 * TLS 1.2/1.3, mTLS, and Server Name Indication (SNI) configuration for {@link ConnectOptions#tls(TlsOptions)}.
 * Immutable: each setter returns a new instance.
 *
 * <p>By default, TLS verifies the server's certificate chain against the JVM trust store and verifies the server's
 * hostname using the standard {@code HTTPS} endpoint identification algorithm. Use {@link #caFile(Path)} or
 * {@link #caPem(byte[])} for a custom CA bundle, {@link #clientCertFile(Path, Path)} or
 * {@link #clientCertPem(byte[], byte[])} for mutual TLS (mTLS), and {@link #sniHost(String)} to override the SNI
 * hostname.
 */
public final class TlsOptions {
    private static final TlsOptions DEFAULTS =
            new TlsOptions(null, null, null, null, null, null, null, null, true, false);

    private final SSLContext customContext;
    private final Path caFile;
    private final byte[] caPem;
    private final Path clientCertFile;
    private final Path clientKeyFile;
    private final byte[] clientCertPem;
    private final byte[] clientKeyPem;
    private final String sniHost;
    private final boolean verifyHostname;
    private final boolean insecureSkipVerify;
    private volatile SSLContext cachedContext;

    private TlsOptions(SSLContext customContext, Path caFile, byte[] caPem, Path clientCertFile, Path clientKeyFile,
            byte[] clientCertPem, byte[] clientKeyPem, String sniHost, boolean verifyHostname,
            boolean insecureSkipVerify) {
        this.customContext = customContext;
        this.caFile = caFile;
        this.caPem = caPem;
        this.clientCertFile = clientCertFile;
        this.clientKeyFile = clientKeyFile;
        this.clientCertPem = clientCertPem;
        this.clientKeyPem = clientKeyPem;
        this.sniHost = sniHost;
        this.verifyHostname = verifyHostname;
        this.insecureSkipVerify = insecureSkipVerify;
    }

    /**
     * Enables TLS with strict certificate chain and hostname verification using the JVM default trust store.
     *
     * @return default TLS options
     */
    public static TlsOptions defaults() {
        return DEFAULTS;
    }

    /**
     * Enables TLS using a caller-provided {@link SSLContext} (for example, backed by JKS/PKCS12 keystores).
     *
     * @param context an initialized {@link SSLContext}
     * @return TLS options backed by {@code context}
     */
    public static TlsOptions of(SSLContext context) {
        return new TlsOptions(Objects.requireNonNull(context, "context"), null, null, null, null, null, null, null,
                true, false);
    }

    /**
     * Trusts the PEM CA certificate bundle in {@code file} instead of the JVM default trust store.
     *
     * @param file path to a PEM file containing one or more X.509 CA certificates
     * @return updated TLS options
     */
    public TlsOptions caFile(Path file) {
        return new TlsOptions(null, Objects.requireNonNull(file, "file"), null, clientCertFile, clientKeyFile,
                clientCertPem, clientKeyPem, sniHost, verifyHostname, insecureSkipVerify);
    }

    /**
     * Trusts the PEM CA certificate bundle in {@code pem} instead of the JVM default trust store.
     *
     * @param pem PEM bytes containing one or more X.509 CA certificates
     * @return updated TLS options
     */
    public TlsOptions caPem(byte[] pem) {
        return new TlsOptions(null, null, Objects.requireNonNull(pem, "pem").clone(), clientCertFile, clientKeyFile,
                clientCertPem, clientKeyPem, sniHost, verifyHostname, insecureSkipVerify);
    }

    /**
     * Presents a client certificate chain and private key from PEM files (mTLS).
     *
     * @param certFile path to the client certificate chain PEM file
     * @param keyFile path to the unencrypted PKCS#8 or PKCS#1 RSA private key PEM file
     * @return updated TLS options
     */
    public TlsOptions clientCertFile(Path certFile, Path keyFile) {
        return new TlsOptions(null, caFile, caPem, Objects.requireNonNull(certFile, "certFile"),
                Objects.requireNonNull(keyFile, "keyFile"), null, null, sniHost, verifyHostname, insecureSkipVerify);
    }

    /**
     * Presents a client certificate chain and private key from PEM bytes (mTLS).
     *
     * @param certPem PEM bytes of the client certificate chain
     * @param keyPem PEM bytes of the unencrypted PKCS#8 or PKCS#1 RSA private key
     * @return updated TLS options
     */
    public TlsOptions clientCertPem(byte[] certPem, byte[] keyPem) {
        return new TlsOptions(null, caFile, caPem, null, null, Objects.requireNonNull(certPem, "certPem").clone(),
                Objects.requireNonNull(keyPem, "keyPem").clone(), sniHost, verifyHostname, insecureSkipVerify);
    }

    /**
     * Overrides the TLS Server Name Indication (SNI) hostname and expected certificate SAN hostname.
     *
     * @param host DNS hostname to send in the TLS ClientHello SNI extension
     * @return updated TLS options
     */
    public TlsOptions sniHost(String host) {
        return new TlsOptions(customContext, caFile, caPem, clientCertFile, clientKeyFile, clientCertPem, clientKeyPem,
                Objects.requireNonNull(host, "host"), verifyHostname, insecureSkipVerify);
    }

    /**
     * Controls whether the server's certificate hostname is checked against the target or SNI host (default
     * {@code true}). When {@code false} (and {@link #insecureSkipVerify(boolean)} is {@code false}), the certificate
     * chain is still verified against the trust store.
     *
     * @param verify whether to verify the server hostname
     * @return updated TLS options
     */
    public TlsOptions verifyHostname(boolean verify) {
        return new TlsOptions(customContext, caFile, caPem, clientCertFile, clientKeyFile, clientCertPem, clientKeyPem,
                sniHost, verify, insecureSkipVerify);
    }

    /**
     * Disables all server certificate and hostname verification (insecure; for development and testing only).
     *
     * @param skip {@code true} to skip certificate validation
     * @return updated TLS options
     */
    public TlsOptions insecureSkipVerify(boolean skip) {
        return new TlsOptions(customContext, caFile, caPem, clientCertFile, clientKeyFile, clientCertPem, clientKeyPem,
                sniHost, verifyHostname, skip);
    }

    String sniHost() {
        return sniHost;
    }

    boolean verifyHostname() {
        return verifyHostname && !insecureSkipVerify;
    }

    /** Validates and initializes the {@link SSLContext} (cached across reconnects and pooled connections). */
    SSLContext sslContext() throws TsdbException {
        SSLContext ctx = cachedContext;
        if (ctx != null)
            return ctx;
        synchronized (this) {
            if (cachedContext != null)
                return cachedContext;
            cachedContext = buildContext();
            return cachedContext;
        }
    }

    private SSLContext buildContext() throws TsdbException {
        if (customContext != null)
            return customContext;
        try {
            TrustManager[] tms;
            if (insecureSkipVerify) {
                tms = new TrustManager[] { new X509TrustManager() {
                    @Override
                    public void checkClientTrusted(X509Certificate[] chain, String authType) {
                    }

                    @Override
                    public void checkServerTrusted(X509Certificate[] chain, String authType) {
                    }

                    @Override
                    public X509Certificate[] getAcceptedIssuers() {
                        return new X509Certificate[0];
                    }
                } };
            } else if (caFile != null || caPem != null) {
                byte[] pem = caPem != null ? caPem : Files.readAllBytes(caFile);
                List<X509Certificate> certs = parseCerts(pem);
                if (certs.isEmpty())
                    throw new TsdbException(Status.ERR_INVALID, "TLS CA PEM contains no certificates", null);
                KeyStore ts = KeyStore.getInstance(KeyStore.getDefaultType());
                ts.load(null, null);
                for (int i = 0; i < certs.size(); i++)
                    ts.setCertificateEntry("ca-" + i, certs.get(i));
                TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
                tmf.init(ts);
                tms = tmf.getTrustManagers();
            } else {
                tms = null; /* JVM default trust store */
            }

            KeyManager[] kms = null;
            if (clientCertFile != null || clientCertPem != null) {
                byte[] cp = clientCertPem != null ? clientCertPem : Files.readAllBytes(clientCertFile);
                byte[] kp = clientKeyPem != null ? clientKeyPem.clone() : Files.readAllBytes(clientKeyFile);
                try {
                    List<X509Certificate> chain = parseCerts(cp);
                    if (chain.isEmpty())
                        throw new TsdbException(Status.ERR_INVALID, "TLS client certificate PEM is empty", null);
                    PrivateKey key = parsePrivateKey(kp);
                    KeyStore ks = KeyStore.getInstance(KeyStore.getDefaultType());
                    ks.load(null, null);
                    char[] empty = new char[0];
                    ks.setKeyEntry("client", key, empty, chain.toArray(new Certificate[0]));
                    KeyManagerFactory kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
                    kmf.init(ks, empty);
                    kms = kmf.getKeyManagers();
                } finally {
                    Arrays.fill(kp, (byte) 0);
                }
            }

            SSLContext ctx = SSLContext.getInstance("TLS");
            ctx.init(kms, tms, new SecureRandom());
            return ctx;
        } catch (TsdbException e) {
            throw e;
        } catch (IOException | GeneralSecurityException e) {
            throw new TsdbException(Status.ERR_INVALID, "TLS configuration failed: " + e.getMessage(), e);
        }
    }

    private static List<X509Certificate> parseCerts(byte[] pem) throws GeneralSecurityException {
        CertificateFactory cf = CertificateFactory.getInstance("X.509");
        Collection<? extends Certificate> all = cf.generateCertificates(new ByteArrayInputStream(pem));
        List<X509Certificate> out = new ArrayList<>(all.size());
        for (Certificate c : all) {
            if (c instanceof X509Certificate x)
                out.add(x);
        }
        return out;
    }

    private static PrivateKey parsePrivateKey(byte[] pemBytes) throws GeneralSecurityException, TsdbException {
        String text = new String(pemBytes, StandardCharsets.US_ASCII);
        String header, footer;
        boolean pkcs1Rsa = false;
        if (text.contains("-----BEGIN PRIVATE KEY-----")) {
            header = "-----BEGIN PRIVATE KEY-----";
            footer = "-----END PRIVATE KEY-----";
        } else if (text.contains("-----BEGIN RSA PRIVATE KEY-----")) {
            header = "-----BEGIN RSA PRIVATE KEY-----";
            footer = "-----END RSA PRIVATE KEY-----";
            pkcs1Rsa = true;
        } else {
            throw new TsdbException(Status.ERR_INVALID,
                    "TLS private key PEM must be unencrypted PKCS#8 (BEGIN PRIVATE KEY) or PKCS#1 RSA", null);
        }
        int s = text.indexOf(header) + header.length();
        int e = text.indexOf(footer, s);
        if (e < 0)
            throw new TsdbException(Status.ERR_INVALID, "malformed TLS private key PEM", null);
        String b64 = text.substring(s, e).replaceAll("\\s+", "");
        byte[] der = Base64.getDecoder().decode(b64);
        if (pkcs1Rsa) {
            byte[] pkcs1 = der;
            der = wrapPkcs1RsaAsPkcs8(pkcs1);
            Arrays.fill(pkcs1, (byte) 0);
        }
        try {
            PKCS8EncodedKeySpec spec = new PKCS8EncodedKeySpec(der);
            for (String alg : new String[] { "EC", "RSA", "Ed25519", "Ed448" }) {
                try {
                    return KeyFactory.getInstance(alg).generatePrivate(spec);
                } catch (GeneralSecurityException ignored) {
                    /* try next algorithm */
                }
            }
            throw new TsdbException(Status.ERR_INVALID, "unsupported TLS private key algorithm", null);
        } finally {
            Arrays.fill(der, (byte) 0);
        }
    }

    /** Wraps a PKCS#1 RSAPrivateKey DER inside a PKCS#8 PrivateKeyInfo envelope. */
    private static byte[] wrapPkcs1RsaAsPkcs8(byte[] pkcs1) {
        // Version(0) + AlgorithmIdentifier(rsaEncryption, NULL) + OCTET STRING(pkcs1)
        byte[] algId = {
            0x02, 0x01, 0x00,
            0x30, 0x0d, 0x06, 0x09, 0x2a, (byte) 0x86, 0x48, (byte) 0x86, (byte) 0xf7, 0x0d, 0x01, 0x01, 0x01,
            0x05, 0x00
        };
        byte[] octLen = derLength(pkcs1.length);
        int innerLen = algId.length + 1 + octLen.length + pkcs1.length;
        byte[] seqLen = derLength(innerLen);
        byte[] out = new byte[1 + seqLen.length + innerLen];
        int p = 0;
        out[p++] = 0x30;
        System.arraycopy(seqLen, 0, out, p, seqLen.length);
        p += seqLen.length;
        System.arraycopy(algId, 0, out, p, algId.length);
        p += algId.length;
        out[p++] = 0x04;
        System.arraycopy(octLen, 0, out, p, octLen.length);
        p += octLen.length;
        System.arraycopy(pkcs1, 0, out, p, pkcs1.length);
        return out;
    }

    private static byte[] derLength(int len) {
        if (len < 0x80)
            return new byte[] { (byte) len };
        if (len < 0x100)
            return new byte[] { (byte) 0x81, (byte) len };
        if (len < 0x10000)
            return new byte[] { (byte) 0x82, (byte) (len >>> 8), (byte) len };
        return new byte[] { (byte) 0x83, (byte) (len >>> 16), (byte) (len >>> 8), (byte) len };
    }

    @Override
    public String toString() {
        return "TlsOptions[sniHost=" + sniHost + ", verifyHostname=" + verifyHostname
                + ", insecureSkipVerify=" + insecureSkipVerify + ", customContext=" + (customContext != null)
                + ", hasCa=" + (caFile != null || caPem != null)
                + ", hasClientCert=" + (clientCertFile != null || clientCertPem != null) + "]";
    }
}
