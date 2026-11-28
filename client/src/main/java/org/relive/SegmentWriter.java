package org.relive;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.util.UUID;

import static java.nio.file.StandardOpenOption.CREATE_NEW;
import static java.nio.file.StandardOpenOption.READ;
import static java.nio.file.StandardOpenOption.WRITE;

/** The single writer of one segment file. Callers serialize appends. */
final class SegmentWriter implements AutoCloseable {
    /** Who writes the segment, so readers in this process can recognize it; see {@link LocalSegments}. */
    record Registration(UUID storage, String index, String shard, String owner) {}

    /** Test access: runs between a record's write and its force; throwing fails the force. */
    interface ForceHook { void beforeForce(UUID segment) throws IOException; }
    static volatile ForceHook forceHook;

    private final UUID id;
    private final FileChannel channel;
    private final LocalSegments.Handle handle;
    private long durable;
    // Statistics of the forced records only, so a seal at the last durable length describes exactly its records.
    private long rows, minTs = Long.MAX_VALUE, maxTs;
    private String lower, upper;
    private boolean failed;
    private long activation = -1;

    private SegmentWriter(UUID id, FileChannel channel, LocalSegments.Handle handle) {
        this.id = id;
        this.channel = channel;
        this.handle = handle;
        this.durable = SegmentFormat.HEADER_BYTES;
    }

    /** Creates the file and forces it with its directory entry; the caller then registers it as READY. */
    static SegmentWriter create(Path directory, UUID id) throws IOException { return create(directory, id, null); }

    /**
     * As {@link #create(Path, UUID)}; with a registration, readers in this process learn the file's durable end from this
     * writer once the file exists.
     */
    static SegmentWriter create(Path directory, UUID id, Registration registration) throws IOException {
        Path path = path(directory, id);
        FileChannel channel = FileChannel.open(path, CREATE_NEW, WRITE);
        try {
            write(channel, ByteBuffer.wrap(SegmentFormat.MAGIC), 0);
            channel.force(true);
            try (var parent = FileChannel.open(directory, READ)) { parent.force(true); }
            LocalSegments.Handle handle = null;
            if (registration != null) {
                handle = LocalSegments.register(registration.storage(), id, registration.index(), registration.shard(),
                        registration.owner(), path, SegmentFormat.HEADER_BYTES);
                // Opened here, off the append path, so the first query of a new segment does not wait for an OPEN.
                try { handle.readChannel(FileChannel.open(path, READ)); }
                catch (IOException unavailable) { /* readers open their own */ }
            }
            return new SegmentWriter(id, channel, handle);
        } catch (IOException | RuntimeException error) {
            try { channel.close(); } catch (IOException close) { error.addSuppressed(close); }
            throw error;
        }
    }

    static Path path(Path directory, UUID id) { return directory.resolve(id + ".seg"); }

    UUID id() { return id; }
    long durable() { return durable; }
    boolean failed() { return failed; }
    long rows() { return rows; }
    long minTs() { return rows == 0 ? 0 : minTs; }
    long maxTs() { return maxTs; }
    /** Generation of the confirmed rotation that activated this segment, or -1 before it. */
    long activation() { return activation; }

    void activated(long generation) {
        activation = generation;
        if (handle != null) handle.activated(generation);
    }

    /** The final state if no further record is appended: the end of the last forced record. */
    LayoutEvent.Sealed sealed() {
        return rows == 0 ? LayoutEvent.Sealed.empty(id)
                : new LayoutEvent.Sealed(id, durable, rows, minTs, maxTs, Layout.bound(lower), Layout.bound(upper));
    }

    /**
     * Appends one whole record and forces it; a failure retires this writer for good. The record holds
     * {@code rowCount} rows with timestamps in [minimumTs, maximumTs] and keys in [lowest, highest]. The durable end
     * that readers in this process use advances only after the force succeeded, and before this call returns.
     */
    void append(byte[] record, long rowCount, long minimumTs, long maximumTs, String lowest, String highest,
                ClientMetrics metrics) throws IOException {
        if (failed) throw new IOException("Segment writer is failed: " + id);
        try {
            long started = System.nanoTime();
            write(channel, ByteBuffer.wrap(record), durable);
            long written = System.nanoTime();
            metrics.write.record(written - started);
            var hook = forceHook;
            if (hook != null) hook.beforeForce(id);
            channel.force(false);
            metrics.fsync.record(System.nanoTime() - written);
        } catch (IOException | RuntimeException error) {
            failed = true;
            if (handle != null) handle.retire();
            throw error;
        }
        durable += record.length;
        if (handle != null) handle.advance(durable);
        rows += rowCount;
        minTs = Math.min(minTs, minimumTs);
        maxTs = Math.max(maxTs, maximumTs);
        if (lower == null || lowest.compareTo(lower) < 0) lower = lowest;
        if (upper == null || highest.compareTo(upper) > 0) upper = highest;
    }

    private static void write(FileChannel channel, ByteBuffer bytes, long position) throws IOException {
        while (bytes.hasRemaining()) {
            int written = channel.write(bytes, position);
            if (written <= 0) throw new IOException("Segment write made no progress");
            position += written;
        }
    }

    @Override public void close() throws IOException {
        try {
            channel.close();
        } finally {
            if (handle != null) handle.close();
        }
    }
}
