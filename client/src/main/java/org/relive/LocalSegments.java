package org.relive;

import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.LongAdder;

/**
 * Segments written by writers in this process, by storage identity and segment ID. A writer registers its file when it
 * creates it and publishes the end of its last forced record, so a reader in this process can take that end as the
 * length to read instead of asking the filesystem. The registry is never consulted to decide that a segment exists or is
 * empty: a reader that finds no handle uses the uncached protocol.
 */
final class LocalSegments {
    /** Lifecycle of a registered file. Only {@code durable} grows, and only while the writer is open. */
    enum State { PREPARED, ACTIVE, RETIRED, CLOSED }

    record Key(UUID storage, UUID segment) {}

    /** One writer's segment. Fields are published with volatile writes; the writer serializes its own updates. */
    static final class Handle {
        final UUID storage, segment;
        final String index, shard, owner;
        final Path path;
        private volatile long durable;
        private volatile long activation = -1;
        private volatile State state = State.PREPARED;
        /** A read-only descriptor the writer opened while preparing the file, so readers need no OPEN of their own. */
        private volatile java.nio.channels.FileChannel readChannel;

        private Handle(UUID storage, UUID segment, String index, String shard, String owner, Path path, long durable) {
            this.storage = storage;
            this.segment = segment;
            this.index = index;
            this.shard = shard;
            this.owner = owner;
            this.path = path;
            this.durable = durable;
        }

        /** The writer's shared read descriptor, or null once it is closed; a reader may find it closed at any time. */
        java.nio.channels.FileChannel readChannel() { return readChannel; }

        void readChannel(java.nio.channels.FileChannel channel) { readChannel = channel; }

        /** The end of the last record whose write and force both succeeded. */
        long durable() { return durable; }
        State state() { return state; }
        /** Generation of the confirmed rotation that activated this segment, or -1. */
        long activation() { return activation; }

        /** Called after a record's force succeeded and before its write returns. */
        void advance(long end) {
            if (state == State.RETIRED || state == State.CLOSED)
                throw new IllegalStateException("A retired segment cannot grow: " + segment);
            if (end < durable) throw new IllegalStateException("A durable end cannot move backwards: " + segment);
            durable = end;
        }

        void activated(long generation) {
            activation = generation;
            if (state == State.PREPARED) state = State.ACTIVE;
        }

        /** The writer stopped appending: its durable end is final. */
        void retire() { if (state != State.CLOSED) state = State.RETIRED; }

        /**
         * The writer stopped and closed its write descriptor; the final end stays known for readers of older layouts.
         * The shared read descriptor stays open, so the reader that decodes the last records does not have to OPEN the
         * file in its query, behind the spare creations that a rotation starts; {@link LocalSegments} closes it later.
         */
        void close() {
            state = State.CLOSED;
            LocalSegments.closed(this);
        }

        private void closeReadChannel() {
            var channel = readChannel;
            readChannel = null;
            if (channel != null) try { channel.close(); } catch (java.io.IOException ignored) { /* readers reopen */ }
        }

        boolean matches(UUID storage, UUID segment, Path path) {
            return this.storage.equals(storage) && this.segment.equals(segment) && this.path.equals(path);
        }
    }

    /** Closed writers whose final ends stay known; older entries fall back to the uncached protocol. */
    static final int RETAINED_CLOSED = 4096;
    /** Closed writers whose shared read descriptors stay open; older ones are closed and readers open their own. */
    static volatile int retainedOpen = 256;

    private static final ConcurrentHashMap<Key, Handle> HANDLES = new ConcurrentHashMap<>();
    private static final LinkedHashMap<Key, Handle> CLOSED = new LinkedHashMap<>();
    static final LongAdder REGISTERED = new LongAdder(), FORGOTTEN = new LongAdder();

    private LocalSegments() {}

    static Handle register(UUID storage, UUID segment, String index, String shard, String owner, Path path, long durable) {
        var handle = new Handle(storage, segment, index, shard, owner, path.toAbsolutePath().normalize(), durable);
        if (HANDLES.putIfAbsent(new Key(storage, segment), handle) != null)
            throw new IllegalStateException("Segment registered twice in this process: " + segment);
        REGISTERED.increment();
        return handle;
    }

    /** The handle of a segment written in this process, or null when its writer is unknown here. */
    static Handle find(UUID storage, UUID segment, Path path) {
        var handle = HANDLES.get(new Key(storage, segment));
        return handle != null && handle.matches(storage, segment, path.toAbsolutePath().normalize()) ? handle : null;
    }

    private static void closed(Handle handle) {
        synchronized (CLOSED) {
            var key = new Key(handle.storage, handle.segment);
            CLOSED.put(key, handle);
            var iterator = CLOSED.entrySet().iterator();
            while (CLOSED.size() > RETAINED_CLOSED && iterator.hasNext()) {
                Map.Entry<Key, Handle> oldest = iterator.next();
                iterator.remove();
                oldest.getValue().closeReadChannel();
                HANDLES.remove(oldest.getKey(), oldest.getValue());
                FORGOTTEN.increment();
            }
            // Insertion order is closing order: all but the newest retainedOpen closed handles give up their descriptor.
            int open = CLOSED.size();
            for (var retained : CLOSED.values()) {
                if (open-- <= retainedOpen) break;
                retained.closeReadChannel();
            }
        }
    }

    static int size() { return HANDLES.size(); }

    /** Test access: readers in this process no longer know the segment's writer, as in another process. */
    static void forget(UUID storage, UUID segment) {
        synchronized (CLOSED) {
            var key = new Key(storage, segment);
            var handle = HANDLES.remove(key);
            CLOSED.remove(key);
            if (handle != null && handle.state == State.CLOSED) handle.closeReadChannel();
        }
    }

    /** Closed handles that still hold a shared read descriptor. */
    static int openClosed() {
        synchronized (CLOSED) {
            int open = 0;
            for (var handle : CLOSED.values()) if (handle.readChannel != null) open++;
            return open;
        }
    }
}
