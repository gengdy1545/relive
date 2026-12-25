package org.relive;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.Executor;

/**
 * Decoded rows of one segment, shared by the queries of a process. Each query fixes, per segment, the end of the
 * prefix it reads (its bound): rows decoded later by other queries are invisible to it.
 *
 * <p>A growing segment's readable end (READY or ACTIVE in a cached layout) is found in one of three ways:
 * <ul>
 *   <li><b>local</b>: a writer in this process ({@link LocalSegments}) published the end of its last forced record before
 *   returning that record's write. A read samples it after the query began and reads up to it through the page cache,
 *   which on this host already holds what the writer wrote. Every record within it is complete and forced, so a record
 *   that fails there is corruption, not an unfinished write.</li>
 *   <li><b>uncached</b>: any other writer. An uncached read from the decoded end, started after the query, reads to the
 *   server's end of file.</li>
 *   <li><b>same mount</b> (opt-in): a writer in another process of this host on the same superblock. Its writes reach
 *   this host's page cache and file size before they are forced. Reading those after the query began covers every ACK
 *   and avoids uncached reads, which would make that writer's next buffered write wait (inode_dio_wait).</li>
 * </ul>
 * With {@code adaptive} off, every growing-tail read is a block-aligned uncached read.
 */
final class SegmentView implements ReadCache.Resource {
    /** The same key and timestamp hold different values. */
    static final class Conflict extends IOException {
        Conflict(String message) { super(message); }
    }

    record Version(String key, long ts) implements Comparable<Version> {
        @Override public int compareTo(Version other) {
            int c = key.compareTo(other.key);
            return c == 0 ? Long.compare(other.ts, ts) : c;
        }
    }
    private record Entry(SortedRun.Row row, long recordStart) {}

    private static final long ROW_OVERHEAD = 160;

    private final Path path;
    private final int visibilityTimeoutMillis;
    private final boolean adaptive;
    private final LocalSegments.Handle local;
    private final boolean sameMount;
    private final SegmentFile file;
    private final Coalescer<Long> fresh;
    private final ConcurrentSkipListMap<Version, Entry> rows = new ConcurrentSkipListMap<>();
    // Refresh and promotion run under the view monitor. Protect the compact index separately
    // so a query with an earlier bound never waits for another query's filesystem I/O.
    private volatile SegmentPointIndex compact = new SegmentPointIndex();
    // Written under this monitor: the end of the decoded prefix; zero until the header is checked.
    private volatile long decoded;
    // Under this monitor: the timestamp range of the decoded rows, and the final length checked against its seal.
    private long minTs = Long.MAX_VALUE, maxTs = Long.MIN_VALUE;
    private volatile long checked = -1;
    /** The final length once some layout showed the segment sealed; no read goes past it afterwards. */
    private volatile long finalLength = -1;
    private volatile long weight = 1024;
    // Under this monitor: bytes within a cached size did not parse, so the next page-cache read of them bypasses caches.
    private boolean bypass;
    private volatile boolean rebuilding;

    /**
     * {@code storage} and {@code segment} identify the file for {@link LocalSegments}; {@code io} counts its reads.
     * {@code sameMount} says that the segment's writer is another process on this host that uses this mount's
     * superblock, so it shares this host's page cache and file size with the reader.
     */
    SegmentView(Path path, UUID storage, UUID segment, boolean sameMount, int visibilityTimeoutMillis, Executor executor,
                CfsIo io, boolean adaptive) {
        this(path, storage, segment, sameMount, visibilityTimeoutMillis, executor, io, adaptive, -1L);
    }

    /** Creates a view, optionally pre-initialized with a known seal length so kind and rebuild telemetry stay exact. */
    SegmentView(Path path, UUID storage, UUID segment, boolean sameMount, int visibilityTimeoutMillis, Executor executor,
                CfsIo io, boolean adaptive, long knownFinalLength) {
        this(path, adaptive && storage != null ? LocalSegments.find(storage, segment, path) : null, sameMount,
                visibilityTimeoutMillis, executor, adaptive, local -> new SegmentFile(path, local, io, visibilityTimeoutMillis),
                knownFinalLength);
    }

    /** Binds a segment's tail policy to its file accessor and optional local writer. */
    SegmentView(Path path, LocalSegments.Handle local, boolean sameMount, int visibilityTimeoutMillis, Executor executor,
                boolean adaptive, java.util.function.Function<LocalSegments.Handle, SegmentFile> files) {
        this(path, local, sameMount, visibilityTimeoutMillis, executor, adaptive, files, -1L);
    }

    private SegmentView(Path path, LocalSegments.Handle local, boolean sameMount, int visibilityTimeoutMillis, Executor executor,
                        boolean adaptive, java.util.function.Function<LocalSegments.Handle, SegmentFile> files,
                        long knownFinalLength) {
        this.path = path;
        this.visibilityTimeoutMillis = visibilityTimeoutMillis;
        this.adaptive = adaptive;
        this.local = local;
        this.sameMount = adaptive && local == null && sameMount;
        this.file = files.apply(local);
        if (knownFinalLength >= SegmentFormat.HEADER_BYTES) this.finalLength = knownFinalLength;
        // A writer sharing this host's superblock updates its page cache and file size before it forces, so a size
        // sampled after the query began covers every acknowledged record, as a read from the server would.
        this.fresh = new Coalescer<>(executor, () -> !adaptive ? extendAligned()
                : this.sameMount && file.cachedSizeAvailable() ? extendSameMount() : extendFresh());
        ProcessMetrics.viewOpens.increment();
    }

    /** Counts this view's first decoding as the rebuild of an evicted view. */
    void rebuilding() {
        rebuilding = true;
        ProcessMetrics.rebuilds.increment();
        if (finalLength < 0) ProcessMetrics.activeRebuilds.increment();
    }

    /**
     * Decodes every record a query that calls this now may need, and returns the query's bound: the end of the prefix it
     * reads. A local segment is extended in the calling thread. Other reads are shared with concurrent queries of the
     * same segment: every query waits for a read that starts after this call.
     */
    CompletableFuture<Long> refresh() {
        if (local != null) {
            try { return CompletableFuture.completedFuture(extendLocal()); }
            catch (IOException | RuntimeException failure) { return CompletableFuture.failedFuture(failure); }
        }
        return fresh.get();
    }

    /** Whether a previous load already decoded exactly this sealed segment and checked it against its descriptor. */
    boolean loadedThrough(Layout.Segment sealed) { return checked == sealed.length() && decoded == sealed.length(); }

    long decoded() { return decoded; }

    /** A different layout can have learned the seal even if its attempt to read all sealed bytes failed. */
    private long checkedBound(long bound) throws IOException {
        if (bound < finalLength) throw new IOException("Segment ends before its known final length: " + path);
        return bound;
    }
    /**
     * Decodes a sealed segment through its final length, then checks its descriptor against the records: key bounds
     * and timestamps that disagree with them could exclude the segment from reads that need it, so they fail the
     * read like corruption.
     */
    synchronized void loadThrough(Layout.Segment sealed) throws IOException {
        loadThrough(sealed.length());
        if (checked == sealed.length()) return;
        if (compact != null ? !compact.matchesSeal(sealed) : !orderedMatchesSeal(sealed))
            throw new IOException("Segment differs from its seal: " + path);
        checked = sealed.length();
    }

    private boolean orderedMatchesSeal(Layout.Segment sealed) {
        return !rows.isEmpty() && (sealed.lower() == null || rows.firstKey().key().equals(sealed.lower()))
                && (sealed.upper() == null || rows.lastKey().key().equals(sealed.upper()))
                && minTs == sealed.minTs() && maxTs == sealed.maxTs();
    }

    /**
     * Decodes a sealed segment through its final length, or fails if it is corrupt or shorter. Only the bytes after
     * the prefix this view already validated are read, and none after the final length: through the page cache when a
     * writer in this process wrote them, else uncached. Every byte within the final length was forced before the seal,
     * so a record that fails twice at one offset is corruption.
     */
    synchronized void loadThrough(long length) throws IOException {
        if (length < SegmentFormat.HEADER_BYTES) throw new IOException("Invalid final length of segment " + path);
        if (finalLength >= 0 && finalLength != length) throw new IOException("Segment sealed at two final lengths: " + path);
        finalLength = length;
        if (decoded > length) {
            // A previously observed unconfirmed suffix must not survive a shorter seal.
            promote();
            truncate(length);
        }
        if (decoded == length) return;
        ProcessMetrics.sealedLoads.increment();
        if (local != null) ProcessMetrics.sealedLocalLoads.increment();
        long deadline = System.nanoTime() + visibilityTimeoutMillis * 1_000_000L;
        long suspect = -1;
        boolean uncached = local == null || !adaptive;
        while (decoded < length) {
            long base = decoded;
            var bytes = !adaptive ? file.uncachedAlignedRange(base, length) : uncached ? file.uncached(base, length) : file.buffered(base, length);
            ProcessMetrics.sealedLoadBytes.add(bytes.length);
            var progress = decode(bytes, bytes.length);
            decoded = base + progress.consumed();
            if (progress.stop() == Stop.BAD) {
                // Every sealed byte was durable before the seal: a second failure at one offset is corruption.
                if (suspect == decoded) throw new IOException("Corrupt segment record at offset " + decoded + " of " + path);
                suspect = decoded;
                uncached = true;
            } else if (progress.consumed() == 0) {
                if (System.nanoTime() > deadline) throw new IOException("Sealed segment ends before its final length: " + path);
                // A page cache that lags the writer, or a lookup that lags the server: read from the server.
                if (!uncached) uncached = true;
                else pause();
            }
        }
        rebuilding = false;
    }

    /** Reads to the end a writer in this process forced; everything within it must be valid. */
    private synchronized long extendLocal() throws IOException {
        long bound = local.durable();
        long limit = finalLength;
        if (limit >= 0 && bound > limit) throw new IOException("Segment's durable end passed its final length: " + path);
        ProcessMetrics.tailLocal.increment();
        if (bound <= decoded) {
            ProcessMetrics.tailSkips.increment();
            return checkedBound(bound);
        }
        ProcessMetrics.tailNewBytes.add(bound - decoded);
        long started = System.nanoTime();
        boolean uncached = false;
        long suspect = -1;
        while (decoded < bound) {
            long base = decoded;
            ProcessMetrics.tailRequestedBytes.add(bound - base);
            var bytes = uncached ? file.uncached(base, bound) : file.buffered(base, bound);
            ProcessMetrics.tailReturnedBytes.add(bytes.length);
            if (bytes.length < bound - base) ProcessMetrics.tailShortReads.increment();
            var progress = decode(bytes, bytes.length);
            decoded = base + progress.consumed();
            if (decoded == bound) break;
            if (progress.stop() == Stop.BAD) {
                // Within the durable end, a failing record is never one that is still arriving.
                if (suspect == decoded) throw new IOException("Corrupt segment record at offset " + decoded + " of " + path);
                suspect = decoded;
            } else if (uncached && progress.consumed() == 0) {
                throw new IOException("Segment is shorter than its durable end " + bound + ": " + path);
            }
            ProcessMetrics.tailUncachedRetries.increment();
            uncached = true;
        }
        ProcessMetrics.tailRead.record(System.nanoTime() - started);
        rebuilding = false;
        return checkedBound(bound);
    }

    /** Reads from the decoded end to the server's end of file, exactly; see {@link #scanTail}. */
    private synchronized long extendFresh() throws IOException {
        long started = System.nanoTime();
        long suspect = -1;
        while (true) {
            long base = decoded;
            var tail = file.uncachedToEnd(base, finalLength);
            (file.exact() ? ProcessMetrics.tailDirectExact : ProcessMetrics.tailDirectAligned).increment();
            ProcessMetrics.tailReturnedBytes.add(tail.bytes().length);
            if (tail.end() < base) throw new IOException("Segment is shorter than its decoded prefix: " + path);
            if (tail.bytes().length == 0) ProcessMetrics.tailSkips.increment();
            var progress = decode(tail.bytes(), tail.bytes().length);
            decoded = base + progress.consumed();
            if (progress.stop() != Stop.BAD || !progress.successor()) {
                unverified(tail.end());
                break;
            }
            suspect = successor(suspect);
        }
        ProcessMetrics.tailRead.record(System.nanoTime() - started);
        rebuilding = false;
        return checkedBound(decoded);
    }

    /** The block-aligned uncached read used by the non-adaptive path; never past a final length. */
    private synchronized long extendAligned() throws IOException {
        long started = System.nanoTime();
        long suspect = -1;
        while (true) {
            long base = decoded;
            if (finalLength >= 0 && base >= finalLength) break;
            DirectReader.Tail tail;
            if (finalLength < 0) tail = file.uncachedAlignedToEnd(base);
            else {
                var bytes = file.uncachedAlignedRange(base, finalLength);
                tail = new DirectReader.Tail(bytes, base + bytes.length);
            }
            ProcessMetrics.tailDirectAligned.increment();
            // The read starts at the block boundary below the decoded end: those bytes are read again.
            long repeated = Math.floorMod(base, (long) file.alignment());
            ProcessMetrics.tailReturnedBytes.add(tail.bytes().length + repeated);
            ProcessMetrics.tailDuplicateBytes.add(repeated);
            if (tail.end() < base) throw new IOException("Segment is shorter than its decoded prefix: " + path);
            var progress = decode(tail.bytes(), tail.bytes().length);
            decoded = base + progress.consumed();
            if (progress.stop() != Stop.BAD || !progress.successor()) {
                unverified(tail.end());
                break;
            }
            suspect = successor(suspect);
        }
        ProcessMetrics.tailRead.record(System.nanoTime() - started);
        rebuilding = false;
        return checkedBound(decoded);
    }

    /**
     * Fixes this refresh's bound L from the file size shared with the writer on this mount, then reads [decoded, L)
     * through the page cache. Bytes appended after L wait for a later refresh. Bytes within L that do not parse or a
     * short read are retried uncached next time. A failing record with a valid successor is re-read uncached within L
     * at once and, if it fails again, is corruption.
     */
    private synchronized long extendSameMount() throws IOException {
        long started = System.nanoTime();
        long length = file.cachedSize();
        ProcessMetrics.tailSameMount.increment();
        if (finalLength >= 0) length = Math.min(length, finalLength);
        if (length <= decoded) ProcessMetrics.tailSkips.increment();
        long suspect = -1;
        while (length > decoded) {
            long base = decoded;
            boolean uncached = bypass;
            if (uncached) ProcessMetrics.tailUncachedRetries.increment();
            else ProcessMetrics.tailNewBytes.add(length - base);
            ProcessMetrics.tailRequestedBytes.add(length - base);
            byte[] bytes = uncached ? file.uncached(base, length) : file.buffered(base, length);
            ProcessMetrics.tailReturnedBytes.add(bytes.length);
            boolean shortRead = bytes.length < length - base;
            if (!uncached && shortRead) ProcessMetrics.tailShortReads.increment();
            var progress = decode(bytes, bytes.length);
            decoded = base + progress.consumed();
            // A record that extends past L is still arriving and is read normally next time; anything else that failed
            // inside L, or a read shorter than L, must not be served from a cache again.
            bypass = !uncached && (progress.stop() == Stop.BAD || shortRead);
            if (progress.stop() != Stop.BAD || !progress.successor()) break;
            suspect = successor(suspect);
            bypass = true;
        }
        unverified(length);
        ProcessMetrics.tailRead.record(System.nanoTime() - started);
        rebuilding = false;
        return checkedBound(decoded);
    }

    /** Counts the bytes between the verified end and the end of file a refresh observed. */
    private void unverified(long observed) {
        if (observed <= decoded) return;
        ProcessMetrics.tailUnverified.increment();
        ProcessMetrics.tailUnverifiedBytes.add(observed - decoded);
    }

    /**
     * The writer forces each record before it writes the next, so a failing record followed by a complete one, or by
     * more bytes than one record can hold, was forced: this read raced its arrival, or the file is corrupt. That proves
     * the record durable, not that its caller received the acknowledgement. Any other failing record is still arriving
     * or belongs to a write whose force failed, and waits for a later read.
     */
    private long successor(long suspect) throws IOException {
        ProcessMetrics.tailSuccessorRetries.increment();
        if (suspect == decoded) throw new IOException("Corrupt segment record at offset " + decoded + " of " + path);
        return decoded;
    }

    private enum Stop { LIMIT, PARTIAL, BAD }

    /** {@code successor} tells whether bytes after a failing record prove that it was forced. */
    private record Progress(int consumed, Stop stop, boolean successor) {}

    /** Decodes and applies consecutive records from the decoded end, counting the work. */
    private Progress decode(byte[] data, int limit) throws IOException {
        long started = System.nanoTime();
        ProcessMetrics.reading(data.length);
        try {
            var progress = scan(data, limit);
            ProcessMetrics.decodedBytes.add(progress.consumed());
            if (rebuilding) ProcessMetrics.rebuildBytes.add(progress.consumed());
            return progress;
        } finally {
            ProcessMetrics.done(data.length);
            ProcessMetrics.decode.record(System.nanoTime() - started);
        }
    }

    /** Applies consecutive records from the decoded end, stopping at the first one not wholly inside {@code limit}. */
    private Progress scan(byte[] data, int limit) throws IOException {
        int position = 0;
        if (decoded == 0) {
            if (data.length < SegmentFormat.HEADER_BYTES) return new Progress(0, Stop.PARTIAL, false);
            if (!SegmentFormat.isHeader(data)) throw new IOException("Invalid segment header: " + path);
            position = SegmentFormat.HEADER_BYTES;
        }
        while (position < limit) {
            var parsed = SegmentFormat.parse(data, position, compact == null);
            switch (parsed.status()) {
                case COMPLETE -> {
                    if (parsed.next() > limit) return new Progress(position, Stop.BAD, false);
                    if (compact == null) {
                        apply(decoded + position, parsed.rows());
                        ProcessMetrics.materializedRows.add(parsed.rows().size());
                    } else {
                        int count = java.nio.ByteBuffer.wrap(data).getInt(position + 4);
                        synchronized (rows) {
                            compact.append(data, position, parsed.next(), decoded + position);
                            weight = 1024 + compact.weight();
                        }
                        countRows(count);
                    }
                    position = parsed.next();
                }
                case INCOMPLETE -> { return new Progress(position, Stop.PARTIAL, false); }
                case INVALID -> {
                    boolean overlong = data.length - position > SegmentFormat.OVERHEAD + SegmentFormat.MAX_PAYLOAD_BYTES;
                    return new Progress(position, Stop.BAD, overlong || followed(data, parsed.next()));
                }
            }
        }
        return new Progress(position, Stop.LIMIT, false);
    }

    /** Whether a complete record lies at a boundary reached by following claimed lengths from {@code next}. */
    private static boolean followed(byte[] data, int next) {
        while (next >= 0 && next < data.length) {
            var parsed = SegmentFormat.parse(data, next);
            if (parsed.status() == SegmentFormat.Status.COMPLETE) return true;
            if (parsed.status() == SegmentFormat.Status.INCOMPLETE || parsed.next() <= next) return false;
            next = parsed.next();
        }
        return false;
    }

    private void apply(long recordStart, java.util.List<SortedRun.Row> record) throws Conflict {
        long added = 0;
        for (var row : record) {
            var previous = rows.putIfAbsent(new Version(row.key(), row.ts()), new Entry(row, recordStart));
            if (previous != null && !Objects.equals(previous.row().value(), row.value()))
                throw new Conflict("Segment " + path + " holds different values of one version");
            if (previous == null) added += footprint(row);
            minTs = Math.min(minTs, row.ts());
            maxTs = Math.max(maxTs, row.ts());
        }
        weight += added;
        countRows(record.size());
    }

    private void countRows(int count) {
        ProcessMetrics.decodedRecords.increment();
        ProcessMetrics.decodedRows.add(count);
        if (rebuilding) ProcessMetrics.rebuildRows.add(count);
    }

    /** Range cursors and removal of an excluded suffix need the ordered representation. */
    private synchronized void promote() {
        if (compact == null) return;
        synchronized (rows) {
            weight = 1024;
            compact.visit((start, row) -> {
                rows.put(new Version(row.key(), row.ts()), new Entry(row, start));
                weight += footprint(row);
                minTs = Math.min(minTs, row.ts());
                maxTs = Math.max(maxTs, row.ts());
            });
            compact = null;
            ProcessMetrics.pointPromotions.increment();
        }
    }

    /** Approximate heap bytes of one decoded row: map node, version, entry and compact strings. */
    private static long footprint(SortedRun.Row row) {
        return ROW_OVERHEAD + 2L * row.key().length() + (row.value() == null ? 0 : row.value().length());
    }

    private void truncate(long length) {
        long dropped = 0;
        for (var entry : rows.entrySet()) if (entry.getValue().recordStart() >= length) {
            rows.remove(entry.getKey());
            dropped += footprint(entry.getValue().row());
        }
        decoded = length;
        weight = Math.max(1024, weight - dropped);
        minTs = Long.MAX_VALUE;
        maxTs = Long.MIN_VALUE;
        for (var version : rows.keySet()) {
            minTs = Math.min(minTs, version.ts());
            maxTs = Math.max(maxTs, version.ts());
        }
    }

    /** One row per key in scan order: the newest version at or below {@code ts}, tombstones included. */
    SortedRun.Rows visible(Protocol.Scan scan, long ts) { return visible(scan, ts, Long.MAX_VALUE); }

    /** As {@link #visible(Protocol.Scan, long)} over the records that start before {@code bound}. */
    SortedRun.Rows visible(Protocol.Scan scan, long ts, long bound) {
        if (compact != null) promote();
        return new VisibleRows(scan, ts, bound);
    }

    SortedRun.Row newest(String key, long ts) { return newest(key, ts, Long.MAX_VALUE); }

    /** The newest version of a key at or below {@code ts} among the records that start before {@code bound}. */
    SortedRun.Row newest(String key, long ts, long bound) {
        if (compact != null) synchronized (rows) {
            if (compact != null) return compact.newest(key, ts, bound);
        }
        var found = rows.ceilingEntry(new Version(key, ts));
        while (found != null && found.getKey().key().equals(key)) {
            if (found.getValue().recordStart() < bound) return found.getValue().row();
            found = rows.higherEntry(found.getKey());
        }
        return null;
    }

    /** Walks keys in scan order, seeking each key's newest version at or below the read timestamp. */
    private final class VisibleRows implements SortedRun.Rows {
        private final Protocol.Scan scan;
        private final long ts, bound;
        private Map.Entry<Version, Entry> cursor;

        VisibleRows(Protocol.Scan scan, long ts, long bound) {
            this.scan = scan;
            this.ts = ts;
            this.bound = bound;
            if (scan.descending()) {
                if (scan.upper() == null) cursor = rows.lastEntry();
                else cursor = scan.upperInclusive() ? rows.floorEntry(new Version(scan.upper(), 0))
                        : rows.lowerEntry(new Version(scan.upper(), Long.MAX_VALUE));
            } else {
                if (scan.lower() == null) cursor = rows.firstEntry();
                else cursor = scan.lowerInclusive() ? rows.ceilingEntry(new Version(scan.lower(), Long.MAX_VALUE))
                        : rows.higherEntry(new Version(scan.lower(), 0));
            }
        }

        @Override public SortedRun.Row next() {
            while (cursor != null) {
                String key = cursor.getKey().key();
                if (!within(key)) return null;
                var found = newest(key, ts, bound);
                cursor = scan.descending() ? rows.lowerEntry(new Version(key, Long.MAX_VALUE))
                        : rows.higherEntry(new Version(key, 0));
                if (found != null) return found;
            }
            return null;
        }

        private boolean within(String key) {
            if (scan.descending()) {
                int c = scan.lower() == null ? 1 : key.compareTo(scan.lower());
                return c > 0 || c == 0 && scan.lowerInclusive();
            }
            int c = scan.upper() == null ? -1 : key.compareTo(scan.upper());
            return c < 0 || c == 0 && scan.upperInclusive();
        }
    }

    private static void pause() throws IOException {
        try { Thread.sleep(20); }
        catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted while reading a segment", interrupted);
        }
    }

    @Override public long weight() { return weight + file.retainedBytes(); }

    @Override public ReadCache.Kind kind() {
        return finalLength >= 0 ? ReadCache.Kind.SEALED_SEGMENT : ReadCache.Kind.ACTIVE_SEGMENT;
    }

    @Override public synchronized void close() throws IOException { file.close(); }
}
