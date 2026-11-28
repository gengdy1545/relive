package org.relive;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedByInterruptException;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.FileChannel;
import java.nio.file.Path;

import static java.nio.file.StandardOpenOption.READ;

/**
 * The descriptors and reads of one segment file for its {@link SegmentView}; the view serializes calls. Three kinds of
 * read are offered, each opened only when first needed:
 * <ul>
 *   <li>buffered: through this host's page cache, on the shared read descriptor of a writer in this process when there is
 *   one, else on a descriptor of its own;</li>
 *   <li>uncached: {@code O_DIRECT}, exactly the requested range through the native library, or aligned to the mount's block
 *   size through Java when the library is unavailable or the file system refuses unaligned reads;</li>
 *   <li>the cached size: {@code statx(STATX_SIZE)} as this host caches it, through the native library only.</li>
 * </ul>
 * Reads stop at the end of file the call observed, so any read may return fewer bytes than asked.
 */
class SegmentFile implements AutoCloseable {
    private final Path path;
    private final LocalSegments.Handle local;
    private final CfsIo io;
    private final int visibilityTimeoutMillis;
    private FileChannel buffered;
    private int bufferedFd = -1, directFd = -1;
    private DirectReader aligned;
    private boolean alignedOnly;

    /**
     * Opens wait up to {@code visibilityTimeoutMillis} for a file that this host cannot find yet: a published segment was
     * forced with its directory first, but a lookup on another mount may lag. Tests extend this class to script the page
     * cache, the server and the cached size separately.
     */
    SegmentFile(Path path, LocalSegments.Handle local, CfsIo io, int visibilityTimeoutMillis) {
        this.path = path;
        this.local = local;
        this.io = io;
        this.visibilityTimeoutMillis = visibilityTimeoutMillis;
        this.alignedOnly = !NativeIo.available();
    }

    private interface Opener<T> { T open() throws IOException; }

    private <T> T open(Opener<T> opener) throws IOException {
        long deadline = System.nanoTime() + visibilityTimeoutMillis * 1_000_000L;
        while (true) {
            try {
                return opener.open();
            } catch (java.nio.file.NoSuchFileException missing) {
                if (System.nanoTime() > deadline) throw missing;
                try { Thread.sleep(20); }
                catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IOException("Interrupted while opening a segment", interrupted);
                }
            }
        }
    }

    boolean exact() { return !alignedOnly; }
    boolean cachedSizeAvailable() { return NativeIo.available(); }

    /** Bytes in [from, to) through the page cache; fewer when the read ends earlier. */
    byte[] buffered(long from, long to) throws IOException {
        int length = Math.toIntExact(to - from);
        var bytes = new byte[length];
        int filled = 0;
        if (local != null && buffered == null) {
            var shared = local.readChannel();
            if (shared != null) {
                try {
                    filled = fill(shared, bytes, from);
                    return filled == length ? bytes : java.util.Arrays.copyOf(bytes, filled);
                } catch (ClosedByInterruptException interrupted) {
                    throw interrupted;
                } catch (ClosedChannelException closed) {
                    // The registry closed the descriptor, or another reader's interrupt did; use one of our own.
                }
            }
            // From here on this view reads through a descriptor of its own, opened in this query.
            ProcessMetrics.sharedChannelFallbacks.increment();
        }
        if (local == null && NativeIo.available()) {
            if (bufferedFd < 0) { bufferedFd = open(() -> NativeIo.openBuffered(path)); io.opening(); }
            filled = nativeRead(bufferedFd, bytes, from);
        } else {
            if (buffered == null) { buffered = open(() -> FileChannel.open(path, READ)); io.opening(); }
            filled = fill(buffered, bytes, from);
        }
        return filled == length ? bytes : java.util.Arrays.copyOf(bytes, filled);
    }

    /**
     * Bytes from {@code from} through the page cache, to the end of file this host caches or to {@code limit} when it is
     * not negative, on a descriptor of this file's own. Without the native library it stands in for the cached size:
     * like that size, the end it finds may lag the server until this host revalidates the file's attributes.
     */
    byte[] bufferedToEnd(long from, long limit) throws IOException {
        if (buffered == null) { buffered = open(() -> FileChannel.open(path, READ)); io.opening(); }
        var out = new java.io.ByteArrayOutputStream();
        var chunk = ByteBuffer.allocate(64 * 1024);
        long position = from;
        while (limit < 0 || position < limit) {
            int want = limit < 0 ? chunk.capacity() : (int) Math.min(chunk.capacity(), limit - position);
            chunk.clear().limit(want);
            io.pread();
            int n = buffered.read(chunk, position);
            if (n <= 0) break;
            io.read(n);
            out.write(chunk.array(), 0, n);
            position += n;
            // A short read is the end of the file as this host sees it.
            if (n < want) break;
            if (chunk.capacity() < DirectBuffers.CHUNK) chunk = ByteBuffer.allocate(Math.min(DirectBuffers.CHUNK, 2 * chunk.capacity()));
        }
        return out.toByteArray();
    }

    private int fill(FileChannel channel, byte[] bytes, long from) throws IOException {
        var buffer = ByteBuffer.wrap(bytes);
        while (buffer.hasRemaining()) {
            io.pread();
            int n = channel.read(buffer, from + buffer.position());
            if (n <= 0) break;
            io.read(n);
        }
        return buffer.position();
    }

    /** Bytes in [from, to) read from the server; fewer at the server's end of file. */
    byte[] uncached(long from, long to) throws IOException {
        if (!alignedOnly) {
            try {
                var bytes = new byte[Math.toIntExact(to - from)];
                int filled = nativeRead(direct(), bytes, from);
                return filled == bytes.length ? bytes : java.util.Arrays.copyOf(bytes, filled);
            } catch (NativeIo.UnalignedException refused) {
                unaligned();
            }
        }
        return aligned().readRange(from, to);
    }

    /** Bytes from {@code from} to the server's end of file, or to {@code limit} when it is not negative. */
    DirectReader.Tail uncachedToEnd(long from, long limit) throws IOException {
        if (limit >= 0) {
            var bytes = uncached(from, Math.max(from, limit));
            return new DirectReader.Tail(bytes, from + bytes.length);
        }
        if (!alignedOnly) {
            try {
                var out = new java.io.ByteArrayOutputStream();
                long position = from;
                var buffer = DirectBuffers.take();
                try {
                    int fd = direct();
                    while (true) {
                        io.pread();
                        int n = NativeIo.pread(fd, buffer, 0, DirectBuffers.CHUNK, position);
                        io.read(n);
                        if (n > 0) {
                            var chunk = new byte[n];
                            buffer.get(0, chunk);
                            out.write(chunk);
                        }
                        position += n;
                        // A short read is the end of file the server reported for this request.
                        if (n < DirectBuffers.CHUNK) break;
                    }
                } finally {
                    DirectBuffers.release(buffer);
                }
                return new DirectReader.Tail(out.toByteArray(), position);
            } catch (NativeIo.UnalignedException refused) {
                unaligned();
            }
        }
        return aligned().readFrom(from);
    }

    /** The block-aligned Java read of earlier versions: [from, to) or fewer bytes. */
    byte[] uncachedAlignedRange(long from, long to) throws IOException { return aligned().readRange(from, to); }

    /** The block-aligned Java read of earlier versions, from {@code from} to the server's end of file. */
    DirectReader.Tail uncachedAlignedToEnd(long from) throws IOException { return aligned().readFrom(from); }

    /** The alignment of {@link #uncachedAlignedToEnd}: the block size the mount reports. */
    int alignment() throws IOException { return aligned().block(); }

    /** The file size this host caches. */
    long cachedSize() throws IOException {
        if (bufferedFd < 0) { bufferedFd = open(() -> NativeIo.openBuffered(path)); io.opening(); }
        return NativeIo.cachedSize(bufferedFd);
    }

    private int nativeRead(int fd, byte[] bytes, long from) throws IOException {
        var buffer = DirectBuffers.take();
        int filled = 0;
        try {
            while (filled < bytes.length) {
                int want = Math.min(DirectBuffers.CHUNK, bytes.length - filled);
                io.pread();
                int n = NativeIo.pread(fd, buffer, 0, want, from + filled);
                io.read(n);
                if (n <= 0) break;
                buffer.get(0, bytes, filled, n);
                filled += n;
                if (n < want) break;
            }
        } finally {
            DirectBuffers.release(buffer);
        }
        return filled;
    }

    private int direct() throws IOException {
        if (directFd < 0) { directFd = open(() -> NativeIo.openDirect(path)); io.opening(); }
        return directFd;
    }

    private void unaligned() throws IOException {
        alignedOnly = true;
        ProcessMetrics.unalignedFallbacks.increment();
        if (directFd >= 0) {
            int fd = directFd;
            directFd = -1;
            NativeIo.close(fd);
        }
    }

    private DirectReader aligned() throws IOException {
        // DirectReader counts its own opening.
        if (aligned == null) aligned = open(() -> new DirectReader(path, io));
        return aligned;
    }

    /** Direct buffers this file holds between reads: only the aligned Java reader keeps one. */
    long retainedBytes() { return aligned == null ? 0 : aligned.retainedBytes(); }

    @Override public void close() throws IOException {
        IOException failure = null;
        try { if (buffered != null) buffered.close(); } catch (IOException e) { failure = e; }
        try { if (bufferedFd >= 0) NativeIo.close(bufferedFd); } catch (IOException e) { if (failure == null) failure = e; }
        try { if (directFd >= 0) NativeIo.close(directFd); } catch (IOException e) { if (failure == null) failure = e; }
        try { if (aligned != null) aligned.close(); } catch (IOException e) { if (failure == null) failure = e; }
        buffered = null;
        bufferedFd = directFd = -1;
        aligned = null;
        if (failure != null) throw failure;
    }
}
