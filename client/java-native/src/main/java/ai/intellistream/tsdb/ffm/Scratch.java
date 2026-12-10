// SPDX-License-Identifier: Apache-2.0
package ai.intellistream.tsdb.ffm;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.SegmentAllocator;

/**
 * Reusable per-connection off-heap bump allocator.
 *
 * <p>Eliminates per-call {@link Arena#ofConfined()} creation and native {@code malloc}/{@code free} page-fault
 * overhead on hot insert and query paths. Starts at {@value #INITIAL_BYTES} bytes, grows lazily up to
 * {@value #MAX_BYTES} bytes when a larger batch arrives, and spills to a temporary {@link Arena#ofConfined()} arena
 * only for one-off allocations beyond {@value #MAX_BYTES} (callers must invoke {@link #reset()} in {@code finally} on
 * the same thread). Owned by one {@link NativeTsdbClient} (not concurrent); the warm block is backed by
 * {@link Arena#ofShared()} so virtual-thread carrier migrations and connection pooling between calls never trip
 * thread-confinement checks.
 */
final class Scratch implements SegmentAllocator, AutoCloseable {
    static final long INITIAL_BYTES = 64L << 10;
    static final long MAX_BYTES = 32L << 20;

    private Arena arena;
    private MemorySegment block;
    private long pos;
    private Arena spill;

    Scratch() {
        Arena a = Arena.ofShared();
        try {
            this.block = a.allocate(INITIAL_BYTES, 64);
        } catch (Throwable t) {
            a.close();
            throw t;
        }
        this.arena = a;
    }

    @Override
    public MemorySegment allocate(long byteSize, long byteAlignment) {
        long at = (pos + byteAlignment - 1) & -byteAlignment;
        long next = at + byteSize;
        if (spill == null && next <= block.byteSize()) {
            pos = next;
            return block.asSlice(at, byteSize);
        }
        pos = next;
        if (spill == null)
            spill = Arena.ofConfined();
        return spill.allocate(byteSize, byteAlignment);
    }

    /** Resets the bump cursor at the end of a call, growing the warm block if it spilled within {@link #MAX_BYTES}. */
    void reset() {
        long needed = pos;
        pos = 0;
        if (spill != null) {
            spill.close();
            spill = null;
            if (needed > block.byteSize() && needed <= MAX_BYTES) {
                long target = nextBlockSize(needed);
                grow(target);
            }
        }
    }

    private static long nextBlockSize(long needed) {
        long rounded = (needed + 0xfffffL) & ~0xfffffL; // whole MiB
        return Math.min(MAX_BYTES, Math.max(INITIAL_BYTES, rounded));
    }

    private void grow(long bytes) {
        try {
            Arena next = Arena.ofShared();
            MemorySegment seg;
            try {
                seg = next.allocate(bytes, 64);
            } catch (Throwable t) {
                next.close();
                throw t;
            }
            Arena old = this.arena;
            this.arena = next;
            this.block = seg;
            if (old != null)
                old.close();
        } catch (OutOfMemoryError | RuntimeException ignored) {
            // Keep the existing warm block if growth fails; future oversized calls simply spill.
        }
    }

    @Override
    public void close() {
        if (spill != null) {
            spill.close();
            spill = null;
        }
        if (arena != null) {
            arena.close();
            arena = null;
            block = MemorySegment.NULL;
        }
        pos = 0;
    }
}
