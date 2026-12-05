// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb;

import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.SelectionKey;
import java.nio.channels.SocketChannel;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.security.cert.Certificate;
import java.security.cert.X509Certificate;
import java.util.List;
import java.util.Locale;

import javax.net.ssl.SNIHostName;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLEngineResult;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSession;

/**
 * Non-blocking TLS transport layered over {@link SocketChannel} using {@link SSLEngine}, sharing
 * {@link TsdbClient}'s {@link java.nio.channels.Selector} and timeout handling.
 */
final class TlsChannel {
    @FunctionalInterface
    interface Waiter {
        void await(int ops) throws IOException;
    }

    private static final ByteBuffer EMPTY = ByteBuffer.allocate(0);

    private final SSLEngine engine;
    private ByteBuffer netIn;
    private ByteBuffer netOut;
    private ByteBuffer appOverflow;

    TlsChannel(TlsOptions opts, String host, int port) throws TsdbException {
        SSLContext ctx = opts.sslContext();
        String effectiveHost = opts.sniHost() != null ? opts.sniHost() : host;
        this.engine = ctx.createSSLEngine(effectiveHost, port);
        this.engine.setUseClientMode(true);
        SSLParameters params = engine.getSSLParameters();
        params.setEndpointIdentificationAlgorithm(opts.verifyHostname() ? "HTTPS" : "");
        if (effectiveHost != null && !effectiveHost.isEmpty() && !isIpLiteral(effectiveHost)) {
            params.setServerNames(List.of(new SNIHostName(effectiveHost)));
        }
        engine.setSSLParameters(params);
        SSLSession sess = engine.getSession();
        int pktSize = Math.max(sess.getPacketBufferSize(), 16384 + 2048);
        int appSize = Math.max(sess.getApplicationBufferSize(), 16384 + 2048);
        this.netIn = ByteBuffer.allocateDirect(pktSize * 2);
        this.netOut = ByteBuffer.allocateDirect(pktSize * 2);
        this.appOverflow = ByteBuffer.allocateDirect(appSize);
        this.appOverflow.flip(); /* empty read mode */
    }

    private static boolean isIpLiteral(String host) {
        if (host.indexOf(':') >= 0)
            return true; /* IPv6 literal */
        for (int i = 0; i < host.length(); i++) {
            char c = host.charAt(i);
            if ((c < '0' || c > '9') && c != '.')
                return false;
        }
        return !host.isEmpty();
    }

    /** Completes the TLS handshake on {@code ch} using {@code waiter} for non-blocking socket readiness. */
    void handshake(SocketChannel ch, Waiter waiter) throws IOException {
        engine.beginHandshake();
        ByteBuffer tmpApp = ByteBuffer.allocate(engine.getSession().getApplicationBufferSize());
        SSLEngineResult.HandshakeStatus hs = engine.getHandshakeStatus();
        while (hs != SSLEngineResult.HandshakeStatus.FINISHED
                && hs != SSLEngineResult.HandshakeStatus.NOT_HANDSHAKING) {
            switch (hs) {
            case NEED_TASK: {
                Runnable task;
                while ((task = engine.getDelegatedTask()) != null)
                    task.run();
                hs = engine.getHandshakeStatus();
                break;
            }
            case NEED_WRAP: {
                netOut.clear();
                SSLEngineResult res = engine.wrap(EMPTY, netOut);
                if (res.getStatus() == SSLEngineResult.Status.BUFFER_OVERFLOW) {
                    netOut = ByteBuffer.allocateDirect(Math.max(netOut.capacity() * 2,
                            engine.getSession().getPacketBufferSize()));
                    continue;
                }
                if (res.getStatus() == SSLEngineResult.Status.CLOSED)
                    throw new EOFException("TLS closed during handshake");
                netOut.flip();
                flushNetOut(ch, waiter);
                hs = res.getHandshakeStatus();
                break;
            }
            case NEED_UNWRAP: {
                netIn.flip();
                SSLEngineResult res = engine.unwrap(netIn, tmpApp);
                netIn.compact();
                if (res.getStatus() == SSLEngineResult.Status.BUFFER_OVERFLOW) {
                    tmpApp = ByteBuffer.allocate(Math.max(tmpApp.capacity() * 2,
                            engine.getSession().getApplicationBufferSize()));
                    continue;
                }
                if (res.getStatus() == SSLEngineResult.Status.BUFFER_UNDERFLOW) {
                    if (netIn.remaining() == 0) {
                        netIn.flip();
                        ByteBuffer grown = ByteBuffer.allocateDirect(Math.max(netIn.capacity() * 2,
                                engine.getSession().getPacketBufferSize()));
                        grown.put(netIn);
                        netIn = grown;
                    }
                    int r = ch.read(netIn);
                    if (r < 0)
                        throw new EOFException("connection closed during TLS handshake");
                    if (r == 0)
                        waiter.await(SelectionKey.OP_READ);
                    continue;
                }
                if (res.getStatus() == SSLEngineResult.Status.CLOSED)
                    throw new EOFException("TLS closed during handshake");
                if (tmpApp.position() > 0) {
                    tmpApp.flip();
                    appendOverflow(tmpApp);
                    tmpApp.clear();
                }
                hs = res.getHandshakeStatus();
                break;
            }
            default:
                hs = engine.getHandshakeStatus();
                break;
            }
        }
    }

    /** Encrypts and sends all remaining bytes in {@code src} over {@code ch}. Returns ciphertext bytes written. */
    long writeAll(SocketChannel ch, ByteBuffer src, Waiter waiter) throws IOException {
        long written = 0;
        while (src.hasRemaining()) {
            netOut.clear();
            SSLEngineResult res = engine.wrap(src, netOut);
            if (res.getStatus() == SSLEngineResult.Status.BUFFER_OVERFLOW) {
                netOut = ByteBuffer.allocateDirect(Math.max(netOut.capacity() * 2,
                        engine.getSession().getPacketBufferSize()));
                continue;
            }
            if (res.getStatus() == SSLEngineResult.Status.CLOSED)
                throw new EOFException("TLS connection closed");
            netOut.flip();
            written += flushNetOut(ch, waiter);
            runTasksIfNeeded(res.getHandshakeStatus());
        }
        return written;
    }

    /**
     * Reads decrypted application bytes into {@code dst} (write mode). Returns {@code > 0} bytes read, {@code 0}
     * if more socket input is needed (caller will wait or retry), or {@code -1} on clean TLS/TCP EOF.
     */
    int read(SocketChannel ch, ByteBuffer dst, Waiter waiter) throws IOException {
        if (appOverflow.hasRemaining()) {
            return drainOverflow(dst);
        }
        for (;;) {
            if (netIn.position() > 0) {
                netIn.flip();
                int before = dst.position();
                SSLEngineResult res = engine.unwrap(netIn, dst);
                netIn.compact();
                runTasksIfNeeded(res.getHandshakeStatus());
                if (res.getHandshakeStatus() == SSLEngineResult.HandshakeStatus.NEED_WRAP) {
                    wrapPostHandshake(ch, waiter);
                }
                int got = dst.position() - before;
                if (got > 0)
                    return got;
                if (res.getStatus() == SSLEngineResult.Status.BUFFER_OVERFLOW) {
                    int appCap = Math.max(appOverflow.capacity(), engine.getSession().getApplicationBufferSize());
                    if (appOverflow.capacity() < appCap)
                        appOverflow = ByteBuffer.allocateDirect(appCap);
                    appOverflow.clear();
                    netIn.flip();
                    SSLEngineResult res2 = engine.unwrap(netIn, appOverflow);
                    netIn.compact();
                    runTasksIfNeeded(res2.getHandshakeStatus());
                    appOverflow.flip();
                    if (appOverflow.hasRemaining())
                        return drainOverflow(dst);
                    if (res2.getStatus() == SSLEngineResult.Status.CLOSED)
                        return -1;
                    continue;
                }
                if (res.getStatus() == SSLEngineResult.Status.CLOSED)
                    return -1;
                if (res.getStatus() == SSLEngineResult.Status.OK)
                    continue; /* e.g., TLS 1.3 NewSessionTicket consumed 0 app bytes */
                /* BUFFER_UNDERFLOW: need more ciphertext from socket */
            }
            if (netIn.remaining() == 0) {
                netIn.flip();
                ByteBuffer grown = ByteBuffer.allocateDirect(Math.max(netIn.capacity() * 2,
                        engine.getSession().getPacketBufferSize()));
                grown.put(netIn);
                netIn = grown;
            }
            int r = ch.read(netIn);
            if (r < 0)
                return -1;
            if (r == 0)
                waiter.await(SelectionKey.OP_READ);
        }
    }

    /** Computes RFC 5929 §4.1 {@code tls-server-end-point} channel binding bytes of the peer leaf certificate. */
    byte[] channelBinding() throws TsdbException {
        try {
            Certificate[] chain = engine.getSession().getPeerCertificates();
            if (chain == null || chain.length == 0 || !(chain[0] instanceof X509Certificate cert))
                return null;
            String sigAlg = cert.getSigAlgName();
            String upper = sigAlg != null ? sigAlg.toUpperCase(Locale.ROOT) : "";
            String mdName;
            if (upper.contains("SHA384") || upper.contains("SHA-384"))
                mdName = "SHA-384";
            else if (upper.contains("SHA512") || upper.contains("SHA-512"))
                mdName = "SHA-512";
            else
                mdName = "SHA-256"; /* MD5, SHA-1, SHA-256, Ed25519 -> SHA-256 per RFC 5929 §4.1 */
            return MessageDigest.getInstance(mdName).digest(cert.getEncoded());
        } catch (GeneralSecurityException | IOException e) {
            throw new TsdbException(Status.ERR_AUTH, "failed to compute TLS channel binding: " + e.getMessage(), e);
        }
    }

    private long flushNetOut(SocketChannel ch, Waiter waiter) throws IOException {
        long written = 0;
        while (netOut.hasRemaining()) {
            int w = ch.write(netOut);
            written += w;
            if (w == 0)
                waiter.await(SelectionKey.OP_WRITE);
        }
        return written;
    }

    private void wrapPostHandshake(SocketChannel ch, Waiter waiter) throws IOException {
        for (;;) {
            netOut.clear();
            SSLEngineResult res = engine.wrap(EMPTY, netOut);
            if (res.getStatus() == SSLEngineResult.Status.BUFFER_OVERFLOW) {
                netOut = ByteBuffer.allocateDirect(Math.max(netOut.capacity() * 2,
                        engine.getSession().getPacketBufferSize()));
                continue;
            }
            netOut.flip();
            if (netOut.hasRemaining())
                flushNetOut(ch, waiter);
            SSLEngineResult.HandshakeStatus hs = res.getHandshakeStatus();
            runTasksIfNeeded(hs);
            if (engine.getHandshakeStatus() != SSLEngineResult.HandshakeStatus.NEED_WRAP)
                return;
        }
    }

    private void runTasksIfNeeded(SSLEngineResult.HandshakeStatus hs) {
        if (hs == SSLEngineResult.HandshakeStatus.NEED_TASK) {
            Runnable task;
            while ((task = engine.getDelegatedTask()) != null)
                task.run();
        }
    }

    private int drainOverflow(ByteBuffer dst) {
        int take = Math.min(appOverflow.remaining(), dst.remaining());
        int oldLim = appOverflow.limit();
        appOverflow.limit(appOverflow.position() + take);
        dst.put(appOverflow);
        appOverflow.limit(oldLim);
        return take;
    }

    private void appendOverflow(ByteBuffer src) {
        int need = appOverflow.remaining() + src.remaining();
        if (need > appOverflow.capacity()) {
            ByteBuffer grown = ByteBuffer.allocateDirect(Math.max(need, appOverflow.capacity() * 2));
            grown.put(appOverflow);
            grown.put(src);
            grown.flip();
            appOverflow = grown;
        } else {
            appOverflow.compact();
            appOverflow.put(src);
            appOverflow.flip();
        }
    }
}
