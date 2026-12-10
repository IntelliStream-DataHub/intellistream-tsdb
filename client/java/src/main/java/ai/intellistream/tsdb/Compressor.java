// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb;

import com.github.luben.zstd.ZstdCompressCtx;
import java.nio.ByteBuffer;

/**
 * zstd for packed inserts, through zstd-jni (the native library, as the C client uses it). Only this class
 * refers to zstd-jni, so the client still loads, and sends plain arrays, when the library or its native code is
 * missing: {@link #create()} returns null then.
 */
final class Compressor implements AutoCloseable {
    /** The levels zstd accepts ({@code ZSTD_minCLevel}, {@code ZSTD_maxCLevel}). */
    static final int MIN_LEVEL = -(1 << 17), MAX_LEVEL = 22;

    private final ZstdCompressCtx ctx;
    private int level = Integer.MIN_VALUE;
    private byte[] buf = new byte[0];
    private ByteBuffer directSrc = ByteBuffer.allocateDirect(0);

    private Compressor(ZstdCompressCtx ctx) {
        this.ctx = ctx;
    }

    /** A compressor, or null when zstd-jni cannot be loaded. */
    static Compressor create() {
        try {
            return new Compressor(new ZstdCompressCtx());
        } catch (LinkageError e) { /* NoClassDefFoundError, UnsatisfiedLinkError */
            return null;
        }
    }

    /** Compresses {@code src[0, len)} into one zstd frame; returns its length, the bytes are in {@link #out()}. */
    int compress(byte[] src, int len, int level) {
        if (level != this.level) {
            ctx.setLevel(level);
            this.level = level;
        }
        long bound = com.github.luben.zstd.Zstd.compressBound(len);
        if (buf.length < bound)
            buf = new byte[(int) Math.min(bound, Integer.MAX_VALUE - 8)];
        return ctx.compressByteArray(buf, 0, buf.length, src, 0, len);
    }

    /**
     * Compresses {@code src[0, len)} directly into direct {@link ByteBuffer} {@code dst} at {@code dstOff} when the
     * worst-case bound fits in {@code dstCap}, avoiding JNI array pinning and the intermediate copy into {@code dst}.
     * Returns the compressed length, or {@code -1} if {@code dstCap} is too small for the bound.
     */
    int compressInto(byte[] src, int len, int level, ByteBuffer dst, int dstOff, int dstCap) {
        long bound = com.github.luben.zstd.Zstd.compressBound(len);
        if (bound > dstCap)
            return -1;
        if (level != this.level) {
            ctx.setLevel(level);
            this.level = level;
        }
        if (directSrc.capacity() < len) {
            int cap = len <= (1 << 20) ? Math.max(4096, Integer.highestOneBit(Math.max(1, len - 1)) << 1) : len;
            if (cap < len)
                cap = len;
            directSrc = ByteBuffer.allocateDirect(cap);
        }
        if (len > 0)
            directSrc.put(0, src, 0, len);
        return ctx.compressDirectByteBuffer(dst, dstOff, dstCap, directSrc, 0, len);
    }

    byte[] out() {
        return buf;
    }

    /** Compresses {@code src[0, len)} into a standalone zstd frame, or returns {@code null} if zstd-jni is absent. */
    static byte[] compressBlock(byte[] src, int len, int level) {
        try {
            long bound = com.github.luben.zstd.Zstd.compressBound(len);
            if (bound <= 0 || bound > Integer.MAX_VALUE - 8)
                return null;
            byte[] dst = new byte[(int) bound];
            long n = com.github.luben.zstd.Zstd.compressByteArray(dst, 0, dst.length, src, 0, len, level);
            if (com.github.luben.zstd.Zstd.isError(n) || n <= 0)
                return null;
            return java.util.Arrays.copyOf(dst, (int) n);
        } catch (LinkageError | RuntimeException e) {
            return null;
        }
    }

    /** Thrown when zstd-jni cannot be loaded at runtime (distinct from corrupt compressed payloads). */
    @SuppressWarnings("serial")
    static final class UnavailableException extends Exception {
        UnavailableException(Throwable cause) {
            super("zstd-jni unavailable", cause);
        }
    }

    /**
     * Decompresses a zstd frame into exactly {@code expectedLen} bytes.
     * Returns {@code null} when the compressed payload is corrupt or wrong length;
     * throws {@link UnavailableException} when zstd-jni is missing at runtime.
     */
    static byte[] decompressBlock(byte[] src, int off, int len, int expectedLen) throws UnavailableException {
        if (expectedLen < 0)
            return null;
        try {
            byte[] dst = new byte[expectedLen];
            long n = com.github.luben.zstd.Zstd.decompressByteArray(dst, 0, expectedLen, src, off, len);
            if (com.github.luben.zstd.Zstd.isError(n) || n != expectedLen)
                return null;
            return dst;
        } catch (LinkageError e) {
            throw new UnavailableException(e);
        } catch (RuntimeException e) {
            return null;
        }
    }

    @Override
    public void close() {
        ctx.close();
    }
}
