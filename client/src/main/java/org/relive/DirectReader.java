package org.relive;

import com.sun.nio.file.ExtendedOpenOption;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;

import static java.nio.file.StandardOpenOption.READ;

/**
 * Uncached reads through a held descriptor: each read reflects the server's file when it ran, not cached
 * attributes. Not thread-safe; its owner serializes reads.
 */
final class DirectReader implements AutoCloseable {
    private static final int CHUNK = 1 << 20, MAX_CHUNK = 4 << 20;
    private final FileChannel channel;
    private final int block;
    private final CfsIo io;
    private volatile ByteBuffer buffer;

    record Tail(byte[] bytes, long end) {}

    DirectReader(Path path, CfsIo io) throws IOException {
        this.io = io;
        channel = FileChannel.open(path, READ, ExtendedOpenOption.DIRECT);
        io.opening();
        block = Math.toIntExact(Files.getFileStore(path).getBlockSize());
        if (block < 1 || block > MAX_CHUNK) {
            channel.close();
            throw new IOException("Unsupported direct I/O block size " + block + " for " + path);
        }
    }

    private void replaceBuffer(int capacity) {
        // Release our reference before requesting more native memory. Otherwise both buffers must fit at once.
        buffer = null;
        buffer = ByteBuffer.allocateDirect(capacity + block).alignedSlice(block);
    }

    /** Bytes from {@code from} to the end of file observed by this call; {@code end} is the observed length. */
    Tail readFrom(long from) throws IOException {
        long position = from - Math.floorMod(from, (long) block);
        var bytes = new java.io.ByteArrayOutputStream();
        int chunk = Math.max(CHUNK, block);
        while (true) {
            if (buffer == null || buffer.capacity() < chunk) replaceBuffer(chunk);
            buffer.clear();
            buffer.limit(chunk);
            io.pread();
            int read = channel.read(buffer, position);
            io.read(read);
            if (read < 0) break;
            buffer.flip();
            int skip = (int) Math.max(0, from - position);
            if (read > skip) {
                var out = new byte[read - skip];
                buffer.position(skip);
                buffer.get(out);
                bytes.write(out);
            }
            position += read;
            if (read < chunk) break;
            chunk = Math.min(MAX_CHUNK - MAX_CHUNK % block, chunk * 2);
        }
        return new Tail(bytes.toByteArray(), position);
    }

    /**
     * Bytes in [from, to), or fewer when the observed file ends earlier: aligned reads of at most 4 MiB each, for a
     * range whose end is known, such as a sealed segment's final length.
     */
    byte[] readRange(long from, long to) throws IOException {
        if (from < 0 || to < from || to - from > Integer.MAX_VALUE - 2L * MAX_CHUNK) throw new IOException("Invalid read range");
        var bytes = new byte[(int) (to - from)];
        int filled = 0;
        long position = from - Math.floorMod(from, (long) block);
        int chunk = MAX_CHUNK - MAX_CHUNK % block;
        while (position < to) {
            // Round the distance, not the absolute end offset, which can be near Long.MAX_VALUE.
            long remaining = to - position;
            int wanted = (int) Math.min(chunk, remaining + Math.floorMod(-remaining, (long) block));
            if (buffer == null || buffer.capacity() < wanted) {
                // A small seal should not retain a full chunk. Grow geometrically on repeated extensions.
                int capacity = buffer == null ? wanted : Math.max(wanted, Math.min(chunk, 2 * buffer.capacity()));
                replaceBuffer(capacity);
            }
            buffer.clear();
            buffer.limit(wanted);
            io.pread();
            int read = channel.read(buffer, position);
            io.read(read);
            if (read <= 0) break;
            buffer.flip();
            int skip = (int) Math.max(0, from - position);
            int take = (int) Math.min(read - skip, to - from - filled);
            if (take > 0) {
                buffer.position(skip);
                buffer.get(bytes, filled, take);
                filled += take;
            }
            if (read < wanted || read >= remaining) break;
            position += read;
        }
        return filled == bytes.length ? bytes : java.util.Arrays.copyOf(bytes, filled);
    }

    int block() { return block; }

    /** Bytes of the aligned direct buffer this reader keeps between reads. */
    long retainedBytes() {
        var current = buffer;
        return current == null ? 0 : current.capacity() + block;
    }

    @Override public void close() throws IOException {
        buffer = null;
        channel.close();
    }
}
