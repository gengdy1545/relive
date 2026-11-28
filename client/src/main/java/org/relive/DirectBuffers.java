package org.relive;

import java.nio.ByteBuffer;
import java.util.ArrayDeque;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Direct buffers for uncached reads, shared by the process. A buffer is taken for one read and returned at once, so
 * the bytes held are bounded by concurrent reads; up to {@link #RETAINED} bytes of returned buffers are kept for reuse.
 * Every allocated byte is counted until its buffer is dropped, so the read cache can report it.
 */
final class DirectBuffers {
    /** One read request: the NFS rsize on CFS, so a larger request would be split by the client anyway. */
    static final int CHUNK = 1 << 20;
    static final long RETAINED = 16L << 20;
    private static final int ALIGNMENT = 4096;

    private static final ArrayDeque<ByteBuffer> FREE = new ArrayDeque<>();
    private static final AtomicLong ALLOCATED = new AtomicLong(), PEAK = new AtomicLong();
    private static long retained;

    private DirectBuffers() {}

    /** A page-aligned buffer of {@link #CHUNK} bytes; give it back with {@link #release}. */
    static ByteBuffer take() {
        synchronized (FREE) {
            var free = FREE.pollFirst();
            if (free != null) {
                retained -= CHUNK;
                return free.clear().limit(CHUNK);
            }
        }
        long now = ALLOCATED.addAndGet(CHUNK);
        long peak;
        while (now > (peak = PEAK.get()) && !PEAK.compareAndSet(peak, now)) { /* retry */ }
        return ByteBuffer.allocateDirect(CHUNK + ALIGNMENT).alignedSlice(ALIGNMENT).limit(CHUNK);
    }

    static void release(ByteBuffer buffer) {
        synchronized (FREE) {
            if (retained + CHUNK <= RETAINED) {
                FREE.addFirst(buffer);
                retained += CHUNK;
                return;
            }
        }
        // Dropped: the collector frees it; it no longer counts.
        ALLOCATED.addAndGet(-CHUNK);
    }

    static long allocatedBytes() { return ALLOCATED.get(); }
    static long peakBytes() { return PEAK.get(); }
}
