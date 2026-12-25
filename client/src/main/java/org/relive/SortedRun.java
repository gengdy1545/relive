package org.relive;

import java.io.BufferedOutputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.Channels;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.concurrent.atomic.AtomicReferenceFieldUpdater;
import java.util.concurrent.atomic.LongAdder;
import java.util.zip.CRC32C;

import static java.nio.file.StandardOpenOption.*;

/** Immutable ordered records in checksummed blocks, with a sparse block directory and a Bloom filter. */
final class SortedRun implements ReadCache.Resource {
    private static final byte[] MAGIC = "RELVTSC\n".getBytes(StandardCharsets.US_ASCII);
    record Row(String key, long ts, String value) implements Comparable<Row> {
        Row {
            if (key == null || key.isEmpty() || ts < 0) throw new IllegalArgumentException("Invalid row");
        }
        @Override public int compareTo(Row other) {
            int c = key.compareTo(other.key);
            return c == 0 ? Long.compare(other.ts, ts) : c;
        }
    }

    @FunctionalInterface interface Rows { Row next() throws IOException; }
    interface Input extends AutoCloseable {
        long size() throws IOException;
        ByteBuffer read(int length, long offset) throws IOException;
        /** A borrowed view for this query, with no separately owned resources. */
        default Input forReader(ObjectStore objects) throws IOException { return this; }
        @Override void close() throws IOException;
    }
    private static final int BLOCK_BYTES = 16 * 1024, BLOOM_BITS_PER_KEY = 32, BLOOM_PROBES = 11, TAIL_BYTES = 64 * 1024;
    static final int DEFAULT_MIN_PREFETCH_BLOCKS = 512;
    private final Input input;
    private final ReadCache cache;
    private final Object identity;
    private final int readAheadBlocks;
    private final long size;
    // Only query readers retain the Bloom filter. All readers validate the full directory.
    private final long[] blockOffsets, firstOrdinals, bloom;
    private final int[] blockLengths;
    private final String[] firstKeys;
    private final long[] firstTimestamps;
    private final long count;
    private final long minimumTimestamp, maximumTimestamp;
    private final long weight;
    /** Shared across forReader() views; non-null only for adaptive-prefetch-eligible L1 runs. */
    private final RunHeat heat;

    /** Inclusive key bounds of every stored version, including tombstones. */
    record Bounds(String lower, String upper) {
        Bounds {
            Protocol.hex(lower, false, 131072);
            Protocol.hex(upper, false, 131072);
            if (lower.compareTo(upper) > 0) throw new IllegalArgumentException("Invalid file key bounds");
        }
    }

    /**
     * One cursor's position. It retains two blocks because timestamp seeks can revisit the preceding block boundary,
     * and it widens its reads while it moves through consecutive blocks.
     */
    private static final class Block {
        boolean point;
        boolean pointLookup;
        byte[] openingTail;
        DecodedBlock current, previous;
        boolean descending;
        int last = -1, window, initial = 1;

        /** Blocks to fetch on a miss: the planned span first, then doubling while reads stay consecutive. */
        int span(int block, int maximum) {
            boolean consecutive = window > 0 && Math.abs(block - last) == 1;
            window = Math.max(1, Math.min(maximum, consecutive ? window * 2 : initial));
            return window;
        }

        boolean backward(int block) { return last >= 0 && last != block ? last > block : descending; }
    }

    private static final class DecodedBlock implements ReadCache.SpeculativeBlock {
        private static final AtomicReferenceFieldUpdater<DecodedBlock, RunHeat> SPEC_HEAT =
                AtomicReferenceFieldUpdater.newUpdater(DecodedBlock.class, RunHeat.class, "speculativeHeat");

        private final int number;
        private final ByteBuffer rows;
        private final int[] slots;
        private final Object runIdentity;
        private volatile RunHeat speculativeHeat;

        DecodedBlock(int number, ByteBuffer rows, int[] slots, Object runIdentity, RunHeat speculativeHeat) {
            this.number = number;
            this.rows = rows;
            this.slots = slots;
            this.runIdentity = runIdentity;
            this.speculativeHeat = speculativeHeat;
        }

        int number() { return number; }
        ByteBuffer rows() { return rows; }
        int[] slots() { return slots; }
        @Override public long bytes() { return rows.capacity() + 4L * slots.length + 64; }
        @Override public Object runIdentity() { return runIdentity; }
        @Override public boolean speculative() { return speculativeHeat != null; }

        @Override public Runnable detachSpeculativeHit() {
            RunHeat owner = SPEC_HEAT.getAndSet(this, null);
            if (owner == null) return null;
            return () -> owner.onSpeculativeHit(System.nanoTime());
        }

        @Override public boolean dropSpeculative() {
            return SPEC_HEAT.getAndSet(this, null) != null;
        }
    }

    /**
     * Per-L1-SST self-gating controller for adaptive aligned-tile point read-ahead. Shared across all
     * {@link #forReader} views of one cached {@link SortedRun}.
     */
    static final class RunHeat {
        static final int RING_SIZE = 24;
        static final int TIER1_TILE = 8, TIER2_TILE = 16;
        static final int MAX_BYTES_T1 = 144 * 1024, MAX_BYTES_T2 = 288 * 1024;
        static final double MIN_VEL_T1 = 0.0125, MIN_ABS_RATE_T1 = 50.0, MIN_COLD_RATIO_T1 = 0.70;
        static final double MIN_VEL_T2 = 0.005, MIN_ABS_RATE_T2 = 20.0;
        static final long T2_MIN_SPEC_HITS = 16;
        static final long BREAKER_MIN_LOADED = 256;
        static final double BREAKER_MIN_UTIL = 0.20;
        static final long BREAKER_WINDOW_NANOS = TimeUnit.SECONDS.toNanos(5);
        static final long BREAKER_COOLDOWN_NANOS = TimeUnit.SECONDS.toNanos(60);
        private static final long MIN_WINDOW_NANOS = TimeUnit.MILLISECONDS.toNanos(50);

        private final int numBlocks;
        private final long[] discoveryRing = new long[RING_SIZE];
        private final int[] zoneMisses;
        private int ringIndex;
        private long totalDiscoveries;
        private boolean hasSpecLoad;
        private long firstSpecLoadNanos;
        private long windowSpecLoaded;
        private long windowSpecHits;
        private boolean inCooldown;
        private long cooldownUntilNanos;

        // Lock-free 2-epoch (~537 ms per bucket) hit/miss counters for coldRatio.
        private final LongAdder[] epochHits = {new LongAdder(), new LongAdder()};
        private final LongAdder[] epochMisses = {new LongAdder(), new LongAdder()};
        private final AtomicLongArray epochId = new AtomicLongArray(new long[]{Long.MIN_VALUE, Long.MIN_VALUE});

        RunHeat(int numBlocks) {
            this.numBlocks = numBlocks;
            this.zoneMisses = new int[(numBlocks + 255) >>> 8];
        }

        private int bucket(long nowNanos) {
            long epoch = nowNanos >> 29;
            int idx = (int) (epoch & 1L);
            if (epochId.get(idx) != epoch) {
                synchronized (epochId) {
                    if (epochId.get(idx) != epoch) {
                        epochHits[idx].reset();
                        epochMisses[idx].reset();
                        epochId.set(idx, epoch);
                    }
                }
            }
            return idx;
        }

        void recordHit(long nowNanos) {
            epochHits[bucket(nowNanos)].increment();
        }

        private void recordDiscoveryLocked(long nowNanos) {
            discoveryRing[ringIndex] = nowNanos;
            ringIndex = (ringIndex + 1) % RING_SIZE;
            totalDiscoveries++;
        }

        private double coldRatio(long nowNanos) {
            long curEpoch = nowNanos >> 29;
            long hits = 0, misses = 0;
            for (int i = 0; i < 2; i++) {
                long e = epochId.get(i);
                if (e == curEpoch || e == curEpoch - 1) {
                    hits += epochHits[i].sum();
                    misses += epochMisses[i].sum();
                }
            }
            long total = hits + misses;
            return total == 0 ? 1.0 : (double) misses / total;
        }

        synchronized int chooseTileSize(int block, long nowNanos) {
            epochMisses[bucket(nowNanos)].increment();
            recordDiscoveryLocked(nowNanos);
            int zone = block >>> 8;
            int zCount = zoneMisses[zone];
            if (zCount < 2) zoneMisses[zone] = ++zCount;

            // Gate 4: cooldown / rolling hit-utility circuit breaker (wrap-safe nanoTime arithmetic).
            if (inCooldown) {
                if (nowNanos - cooldownUntilNanos < 0) return 1;
                inCooldown = false;
                hasSpecLoad = false;
                windowSpecLoaded = 0;
                windowSpecHits = 0;
            }
            if (windowSpecLoaded >= BREAKER_MIN_LOADED && hasSpecLoad
                    && nowNanos - firstSpecLoadNanos >= BREAKER_WINDOW_NANOS) {
                if ((double) windowSpecHits / windowSpecLoaded < BREAKER_MIN_UTIL) {
                    inCooldown = true;
                    cooldownUntilNanos = nowNanos + BREAKER_COOLDOWN_NANOS;
                    ProcessMetrics.prefetchBreakerTrips.increment();
                    return 1;
                }
                // Roll/decay utility window on pass so later workload phase shifts remain responsive.
                windowSpecLoaded >>>= 1;
                windowSpecHits >>>= 1;
                firstSpecLoadNanos = nowNanos;
            }

            // Gate 3: per-256-block zone spatial confirmation.
            if (zCount < 2) return 1;

            // Gate 2: live discovery velocity (unique misses + first-time speculative hits).
            if (totalDiscoveries < RING_SIZE) return 1;
            long oldest = discoveryRing[ringIndex]; // next slot to overwrite is the oldest of the last RING_SIZE
            long dtNanos = Math.max(nowNanos - oldest, MIN_WINDOW_NANOS);
            double absRate = ((RING_SIZE - 1) * 1e9) / dtNanos;
            double vel = absRate / numBlocks;

            // Tier 2 (K=16): escalate once speculative hits prove spatial reuse while burst remains warm.
            if (windowSpecHits >= T2_MIN_SPEC_HITS && vel >= MIN_VEL_T2 && absRate >= MIN_ABS_RATE_T2) {
                return TIER2_TILE;
            }
            // Tier 1 (K=8): initial entry requires full velocity + absRate + coldRatio >= 0.70;
            // once active, stay in Tier 1 while discovery velocity remains warm so warming doesn't self-cancel.
            if (windowSpecLoaded > 0 && vel >= MIN_VEL_T2 && absRate >= MIN_ABS_RATE_T2) {
                return TIER1_TILE;
            }
            if (vel >= MIN_VEL_T1 && absRate >= MIN_ABS_RATE_T1 && coldRatio(nowNanos) >= MIN_COLD_RATIO_T1) {
                return TIER1_TILE;
            }
            return 1;
        }

        synchronized void onSpeculativeLoaded(int count, long nowNanos) {
            if (count <= 0) return;
            if (!hasSpecLoad) {
                hasSpecLoad = true;
                firstSpecLoadNanos = nowNanos;
            }
            windowSpecLoaded += count;
        }

        synchronized void onSpeculativeHit(long nowNanos) {
            windowSpecHits++;
            recordDiscoveryLocked(nowNanos);
        }

        synchronized long speculativeLoaded() { return windowSpecLoaded; }
        synchronized long speculativeHits() { return windowSpecHits; }
        synchronized boolean inCooldown(long nowNanos) { return inCooldown && nowNanos - cooldownUntilNanos < 0; }
    }
    private record BlockKey(Object run, int number) {}

    /** Owned by the opening point request, never by a shared run or its cache. */
    static final class Opening {
        private SortedRun owner;
        private byte[] tail;
    }

    SortedRun(Input input) throws IOException { this(input, null, null, 0); }

    /** Keep the pinned directory and block identities, but use the querying client's transport. */
    SortedRun forReader(ObjectStore objects) throws IOException {
        var view = input.forReader(objects);
        return view == input ? this : new SortedRun(this, view);
    }

    private SortedRun(SortedRun source, Input view) {
        input = view;
        cache = source.cache;
        identity = source.identity;
        readAheadBlocks = source.readAheadBlocks;
        size = source.size;
        blockOffsets = source.blockOffsets;
        blockLengths = source.blockLengths;
        firstOrdinals = source.firstOrdinals;
        firstKeys = source.firstKeys;
        firstTimestamps = source.firstTimestamps;
        bloom = source.bloom;
        count = source.count;
        minimumTimestamp = source.minimumTimestamp;
        maximumTimestamp = source.maximumTimestamp;
        weight = source.weight;
        heat = source.heat;
    }

    /** Lower scans every assigned version and needs no key membership tests. */
    static SortedRun forMerge(Input input) throws IOException {
        return new SortedRun(input, null, null, 0, null, 0, false, false, DEFAULT_MIN_PREFETCH_BLOCKS);
    }

    /**
     * Blocks read by this run are shared through {@code cache} under its identity, and a cursor moving through
     * consecutive blocks fetches up to {@code readAheadBytes} of them with one read.
     */
    SortedRun(Input input, ReadCache cache, Object identity, int readAheadBytes) throws IOException {
        this(input, cache, identity, readAheadBytes, null);
    }

    SortedRun(Input input, ReadCache cache, Object identity, int readAheadBytes, Opening opening) throws IOException {
        this(input, cache, identity, readAheadBytes, opening, 0, true, false, DEFAULT_MIN_PREFETCH_BLOCKS);
    }

    static final int MAX_TAIL_HINT_BYTES = 16 * 1024 * 1024;

    static boolean usableTail(int tail, long bytes) {
        return tail > TAIL_BYTES && tail <= MAX_TAIL_HINT_BYTES && tail <= bytes - 8;
    }

    SortedRun(Input input, ReadCache cache, Object identity, int readAheadBytes, Opening opening, int hint) throws IOException {
        this(input, cache, identity, readAheadBytes, opening, hint, true, false, DEFAULT_MIN_PREFETCH_BLOCKS);
    }

    SortedRun(Input input, ReadCache cache, Object identity, int readAheadBytes, Opening opening, int hint, boolean retainBloom)
            throws IOException {
        this(input, cache, identity, readAheadBytes, opening, hint, retainBloom, false, DEFAULT_MIN_PREFETCH_BLOCKS);
    }

    SortedRun(Input input, ReadCache cache, Object identity, int readAheadBytes, Opening opening, int hint,
              boolean retainBloom, boolean adaptiveTilePrefetch) throws IOException {
        this(input, cache, identity, readAheadBytes, opening, hint, retainBloom, adaptiveTilePrefetch,
                DEFAULT_MIN_PREFETCH_BLOCKS);
    }

    SortedRun(Input input, ReadCache cache, Object identity, int readAheadBytes, Opening opening, int hint,
              boolean retainBloom, boolean adaptiveTilePrefetch, int minPrefetchBlocks) throws IOException {
        this.input = input;
        this.cache = cache;
        this.identity = identity;
        this.readAheadBlocks = Math.max(1, readAheadBytes / BLOCK_BYTES);
        try {
            size = input.size();
            if (size < 32) throw new IOException("Invalid sorted file header");
            // One read from the end holds the footer and, in smaller files, the directory and the header too.
            // Only the footer determines directory bounds. A short hint costs a prefix read.
            int tail = usableTail(hint, size) ? hint : (int) Math.min(size, TAIL_BYTES);
            long tailStart = size - tail;
            byte[] end = read(tail, tailStart).array();
            if (tailStart == 0 && !Arrays.equals(end, 0, 8, MAGIC, 0, 8)) throw new IOException("Invalid sorted file header");
            ByteBuffer footer = ByteBuffer.wrap(end, tail - 24, 24);
            long directory = footer.getLong();
            int length = footer.getInt(), checksum = footer.getInt();
            byte[] marker = new byte[8];
            footer.get(marker);
            if (!Arrays.equals(marker, MAGIC) || directory < 8 || length < 16 || directory + length != size - 24)
                throw new IOException("Invalid sorted file footer");
            ByteBuffer bytes;
            if (directory >= tailStart) {
                // Parse in place, excluding any opening blocks before the directory and the footer after it.
                bytes = ByteBuffer.wrap(end, (int) (directory - tailStart), length);
            } else {
                int head = (int) (tailStart - directory);
                bytes = ByteBuffer.allocate(length);
                bytes.put(read(head, directory)).put(end, 0, length - head).flip();
            }
            if (crc(bytes.array(), bytes.position(), length) != checksum)
                throw new IOException("Sorted file directory checksum failed");
            int blocks = bytes.getInt();
            if (blocks < 0 || blocks > length / 20) throw new IOException("Invalid sorted block count");
            blockOffsets = new long[blocks];
            blockLengths = new int[blocks];
            firstOrdinals = new long[blocks + 1];
            firstTimestamps = new long[blocks];
            firstKeys = new String[blocks];
            long next = 8;
            for (int b = 0; b < blocks; b++) {
                blockOffsets[b] = bytes.getLong();
                blockLengths[b] = bytes.getInt();
                int rows = bytes.getInt();
                if (blockOffsets[b] != next || blockLengths[b] < 12 || blockLengths[b] > 2 * RowCodec.MAX_FIELD_BYTES + 2 * BLOCK_BYTES || rows < 1)
                    throw new IOException("Invalid sorted block directory");
                next += blockLengths[b] + 4L;
                firstOrdinals[b + 1] = firstOrdinals[b] + rows;
                firstKeys[b] = text(bytes);
                firstTimestamps[b] = bytes.getLong();
                if (firstKeys[b].isEmpty() || firstTimestamps[b] < 0)
                    throw new IOException("Invalid sorted block directory");
                if (b > 0 && compare(firstKeys[b - 1], firstTimestamps[b - 1], firstKeys[b], firstTimestamps[b]) >= 0)
                    throw new IOException("Unordered sorted block directory");
            }
            if (next != directory) throw new IOException("Sorted blocks do not reach the directory");
            count = firstOrdinals[blocks];
            minimumTimestamp = bytes.getLong();
            maximumTimestamp = bytes.getLong();
            if (minimumTimestamp < 0 || maximumTimestamp < minimumTimestamp
                    || count == 0 && (minimumTimestamp != 0 || maximumTimestamp != 0))
                throw new IOException("Invalid sorted timestamp bounds");
            for (long ts : firstTimestamps) if (!mayContainVersion(ts))
                throw new IOException("Sorted timestamp bounds exclude a block");
            int words = bytes.getInt();
            if (words < 8 || words % 8 != 0 || bytes.remaining() != 8L * words) throw new IOException("Invalid sorted Bloom filter");
            long footprint = 64 + (retainBloom ? 8L * words : 0) + 8L * blocks * 3;
            for (String key : firstKeys) footprint += key.length() + 40;
            weight = footprint;
            bloom = retainBloom ? new long[words] : null;
            if (retainBloom) bytes.asLongBuffer().get(bloom);
            heat = (cache != null && adaptiveTilePrefetch && blocks >= minPrefetchBlocks) ? new RunHeat(blocks) : null;
            if (opening != null && directory > tailStart) {
                opening.owner = this;
                opening.tail = end;
            }
        } catch (IOException | RuntimeException error) {
            try { input.close(); } catch (IOException close) { error.addSuppressed(close); }
            throw error instanceof IOException io ? io : new IOException("Invalid sorted file directory", error);
        }
    }

    /** A published file whose length must equal its metadata reference. */
    static final class FileInput implements Input {
        private final FileChannel channel;
        private final long length;
        private final CfsIo io;
        FileInput(Path path, long length, CfsIo io) throws IOException {
            this.io = io;
            io.opening();
            channel = FileChannel.open(path, READ, java.nio.file.LinkOption.NOFOLLOW_LINKS);
            this.length = length;
        }
        public long size() throws IOException {
            if (channel.size() != length) {
                channel.close();
                throw new EOFException("Published sorted data length differs from its descriptor");
            }
            return length;
        }
        public ByteBuffer read(int length, long offset) throws IOException {
            ByteBuffer bytes = ByteBuffer.allocate(length);
            while (bytes.hasRemaining()) {
                io.pread();
                int n = channel.read(bytes, offset + bytes.position());
                io.read(n);
                if (n < 0) throw new EOFException("Incomplete sorted file");
                if (n == 0) throw new IOException("Sorted file read made no progress");
            }
            return bytes.flip();
        }
        public void close() throws IOException { channel.close(); }
    }

    long count() { return count; }
    /** The smallest stored key, from the directory; null for a file without rows. */
    String firstKey() { return firstKeys.length == 0 ? null : firstKeys[0]; }
    long minTs() { return minimumTimestamp; }
    long maxTs() { return maximumTimestamp; }

    /** Check the descriptor fields available without reading a data block. */
    void verifyDirectory(Layout.Run ref) throws IOException {
        if (count != ref.rows() || minTs() != ref.minTs() || maxTs() != ref.maxTs()
                || !ref.lower().equals(firstKey()))
            throw new IOException("SST differs from its layout: " + ref.id());
    }

    /** Bounds cover every stored version, including tombstones; they do not prove source commit coverage. */
    boolean mayContainVersion(long ts) { return count != 0 && ts >= minimumTimestamp && ts <= maximumTimestamp; }

    /** False only when no version of this key is in the file. */
    boolean mayContain(String key) { return mayContain(hash(key)); }

    /** As {@link #mayContain(String)} with {@link #hash}, so one lookup hashes its key once. */
    boolean mayContain(long hash) {
        return bloom == null || mayContain(bloom, hash);
    }

    static boolean mayContain(long[] bloom, long hash) {
        int base = block(bloom, hash);
        for (int i = 0; i < BLOOM_PROBES; i++) {
            int bit = probe(hash, i);
            if ((bloom[base + (bit >>> 6)] & 1L << bit) == 0) return false;
        }
        return true;
    }

    /** Bit {@code i} of the key's block; independent rehashing, since i*step mod 512 sequences overlap across keys. */
    private static int probe(long hash, int i) {
        long h = hash + (i + 1) * 0x9e3779b97f4a7c15L;
        h ^= h >>> 33; h *= 0xff51afd7ed558ccdL; h ^= h >>> 33; h *= 0xc4ceb9fe1a85ec53L;
        return (int) ((h ^ h >>> 33) >>> 55);
    }

    /** First word of the key's 512-bit block: all of a key's probes share one cache line. */
    private static int block(long[] bloom, long hash) {
        return 8 * (int) Long.remainderUnsigned(Long.rotateLeft(hash, 43), bloom.length / 8);
    }

    private Row row(Block cursor, long ordinal) throws IOException {
        int found = Arrays.binarySearch(firstOrdinals, ordinal), block = found >= 0 ? found : -found - 2;
        return row(cursor, block, (int) (ordinal - firstOrdinals[block]));
    }

    private Row row(Block cursor, int block, int slot) throws IOException {
        if (cursor.current == null || block != cursor.current.number()) {
            var previous = cursor.current;
            cursor.current = cursor.previous != null && cursor.previous.number() == block ? cursor.previous : block(cursor, block);
            cursor.previous = previous;
            cursor.last = block;
        }
        return decode(cursor.current.rows(), cursor.current.slots(), slot);
    }

    /** Package-private test hook for inspecting per-run adaptive prefetch state. */
    RunHeat heat() { return heat; }

    int blockCount() { return blockLengths.length; }

    /**
     * Marks every entry in {@code sortedDisjoint} (sorted by lower bound, pairwise disjoint) whose inclusive key range
     * contains at least one stored key of this run (including tombstones). Uses directory fence keys first and caches
     * at most one decoded predecessor block so large internal gaps reject hundreds of untouched runs with at most one read.
     */
    void markOverlapping(Layout.Run ref, List<Layout.Run> sortedDisjoint, boolean[] touched) throws IOException {
        if (firstKeys.length == 0 || sortedDisjoint.isEmpty()) return;
        int cachedIdx = -1;
        DecodedBlock cached = null;
        String cachedLastKey = null;
        for (int j = 0; j < sortedDisjoint.size(); j++) {
            if (touched[j]) continue;
            var target = sortedDisjoint.get(j);
            if (!ref.overlaps(target)) continue;
            String lo = target.lower(), hi = target.upper();
            int b = firstBlockAtOrAfter(lo);
            if (b < firstKeys.length && firstKeys[b].compareTo(hi) <= 0) {
                touched[j] = true;
                continue;
            }
            if (b == 0) continue;
            int pred = b - 1;
            if (pred != cachedIdx) {
                cached = readBlocks(pred, pred + 1, null).get(0);
                int lastSlot = cached.slots().length - 2;
                cachedLastKey = decode(cached.rows(), cached.slots(), lastSlot).key();
                cachedIdx = pred;
            }
            if (cachedLastKey.compareTo(lo) < 0) continue;
            int rowCount = cached.slots().length - 1;
            int low = 0, high = rowCount;
            while (low < high) {
                int mid = (low + high) >>> 1;
                if (decode(cached.rows(), cached.slots(), mid).key().compareTo(lo) < 0) low = mid + 1;
                else high = mid;
            }
            if (low < rowCount && decode(cached.rows(), cached.slots(), low).key().compareTo(hi) <= 0)
                touched[j] = true;
        }
    }

    private int firstBlockAtOrAfter(String key) {
        int low = 0, high = firstKeys.length;
        while (low < high) {
            int mid = (low + high) >>> 1;
            if (firstKeys[mid].compareTo(key) < 0) low = mid + 1;
            else high = mid;
        }
        return low;
    }

    /** Zero-I/O upper-bound estimate of on-disk block bytes overlapping half-open key range {@code [from, to)}. */
    long estimateBytesInRange(String from, String to) {
        if (firstKeys.length == 0) return 0L;
        int start = from == null ? 0 : blockOf(from, Long.MAX_VALUE);
        int end = to == null ? firstKeys.length - 1 : firstBlockAtOrAfter(to) - 1;
        if (end < start) return 0L;
        return blockEnd(end) - blockStart(start);
    }

    private long blockStart(int block) { return block == 0 ? 0 : blockOffsets[block]; }

    private long blockEnd(int block) { return blockOffsets[block] + blockLengths[block] + 4L; }

    private boolean coveredByOpeningTail(byte[] openingTail, int block) {
        return openingTail != null && blockStart(block) >= size - openingTail.length;
    }

    /**
     * A cached block, or one read together with the neighbours its cursor is expected to need next, as far as they
     * are neither cached nor being read by another cursor. Concurrent misses of one block share one read.
     */
    private DecodedBlock block(Block cursor, int block) throws IOException {
        if (cache == null) return readBlocks(block, block + 1, cursor.openingTail).get(0);
        var key = new BlockKey(identity, block);
        DecodedBlock cached = cache.block(key);
        if (cached != null) {
            if (cursor.pointLookup && heat != null) heat.recordHit(System.nanoTime());
            return cached;
        }
        var running = cache.claim(key);
        if (running != null) return (DecodedBlock) Futures.join(running);
        int from = block, to = block + 1;
        long reservedSpecBytes = 0;
        boolean adaptiveTile = false;
        boolean claimsSettled = false;
        long now = 0;
        try {
            cached = cache.block(key);
            if (cached != null) {
                if (cursor.pointLookup && heat != null) heat.recordHit(System.nanoTime());
                cache.loaded(key, cached);
                claimsSettled = true;
                return cached;
            }
            if (cursor.pointLookup && heat != null) {
                if (!coveredByOpeningTail(cursor.openingTail, block)) {
                    now = System.nanoTime();
                    int tile = heat.chooseTileSize(block, now);
                    if (tile > 1) {
                        int maxBytes = tile >= RunHeat.TIER2_TILE ? RunHeat.MAX_BYTES_T2 : RunHeat.MAX_BYTES_T1;
                        if (cache.tryReserveSpeculative(maxBytes, now)) {
                            reservedSpecBytes = maxBytes;
                            int tileStart = block & ~(tile - 1);
                            int tileEnd = Math.min(blockLengths.length, tileStart + tile);
                            // Expand left within aligned tile (non-blocking, bounded by maxBytes).
                            while (from > tileStart) {
                                int prev = from - 1;
                                if (blockEnd(to - 1) - blockStart(prev) > maxBytes) break;
                                if (coveredByOpeningTail(cursor.openingTail, prev)) break;
                                var other = new BlockKey(identity, prev);
                                if (cache.containsBlock(other) || !cache.tryClaimSpeculative(other)) break;
                                if (cache.releaseSpeculativeIfCached(other)) break;
                                from = prev;
                            }
                            // Expand right within aligned tile (non-blocking, bounded by maxBytes).
                            while (to < tileEnd) {
                                int next = to;
                                if (blockEnd(next) - blockStart(from) > maxBytes) break;
                                if (coveredByOpeningTail(cursor.openingTail, next)) break;
                                var other = new BlockKey(identity, next);
                                if (cache.containsBlock(other) || !cache.tryClaimSpeculative(other)) break;
                                if (cache.releaseSpeculativeIfCached(other)) break;
                                to = next + 1;
                            }
                            adaptiveTile = (to - from) > 1;
                        }
                    }
                }
            } else {
                int span = cursor.span(block, readAheadBlocks);
                boolean backward = cursor.backward(block);
                while (to - from < span) {
                    int neighbour = backward ? from - 1 : to;
                    if (neighbour < 0 || neighbour >= blockLengths.length) break;
                    if (coveredByOpeningTail(cursor.openingTail, block) != coveredByOpeningTail(cursor.openingTail, neighbour))
                        break;
                    var other = new BlockKey(identity, neighbour);
                    if (cache.containsBlock(other) || cache.claim(other) != null) break;
                    if (backward) from = neighbour;
                    else to = neighbour + 1;
                }
            }
            if (adaptiveTile) {
                claimsSettled = true;
                return loadAdaptiveTile(from, to, block, cursor.openingTail, now);
            }
            var blocks = readBlocks(from, to, cursor.openingTail);
            var keys = new ArrayList<Object>(to - from);
            for (int b = from; b < to; b++) keys.add(new BlockKey(identity, b));
            cache.loadedBatch(keys, blocks);
            claimsSettled = true;
            return blocks.get(block - from);
        } catch (IOException | RuntimeException | Error failure) {
            // Only fail unsettled claims so we never clobber another thread's subsequent claim.
            if (!claimsSettled) {
                for (int b = from; b < to; b++) cache.failed(new BlockKey(identity, b), failure);
            }
            throw failure;
        } finally {
            if (reservedSpecBytes > 0) cache.releaseSpeculative(reservedSpecBytes);
        }
    }

    /**
     * Fetches an aligned tile in one range read, decodes the demanded block first so corrupt speculative neighbors
     * never fail a valid lookup, and batch-publishes all valid blocks under one cache lock. Owns settlement of every
     * claimed block in {@code [from, to)} on both normal completion and error.
     */
    private DecodedBlock loadAdaptiveTile(int from, int to, int demanded, byte[] openingTail, long now) throws IOException {
        int count = to - from;
        int settledMask = 0; // count <= TIER2_TILE (16), fits comfortably in 32 bits
        try {
            long start = blockStart(from), end = blockEnd(to - 1);
            byte[] bytes;
            if (openingTail != null && start >= size - openingTail.length) {
                bytes = openingTail;
                start = size - openingTail.length;
            } else {
                bytes = read(Math.toIntExact(end - start), start).array();
            }
            if (from == 0 && !Arrays.equals(bytes, 0, 8, MAGIC, 0, 8)) throw new IOException("Invalid sorted file header");

            // Decode demanded block first: any failure aborts and fails all unsettled claims below.
            int demandedOff = (int) (blockOffsets[demanded] - start);
            DecodedBlock demandedBlock = decodeBlock(demanded,
                    Arrays.copyOfRange(bytes, demandedOff, demandedOff + blockLengths[demanded] + 4), null);

            var keys = new ArrayList<Object>(count);
            var decoded = new ArrayList<DecodedBlock>(count);
            int specCount = 0;
            long specBytes = 0;
            for (int b = from; b < to; b++) {
                var blockKey = new BlockKey(identity, b);
                if (b == demanded) {
                    keys.add(blockKey);
                    decoded.add(demandedBlock);
                    continue;
                }
                int off = (int) (blockOffsets[b] - start);
                try {
                    var spec = decodeBlock(b, Arrays.copyOfRange(bytes, off, off + blockLengths[b] + 4), heat);
                    keys.add(blockKey);
                    decoded.add(spec);
                    specCount++;
                    specBytes += spec.bytes();
                } catch (IOException | RuntimeException corruptNeighbor) {
                    // Isolate corrupt undemanded neighbor from the valid demanded lookup.
                    cache.failed(blockKey, corruptNeighbor);
                    settledMask |= 1 << (b - from);
                }
            }
            cache.loadedBatch(keys, decoded);
            settledMask = (1 << count) - 1;
            if (specCount > 0) {
                heat.onSpeculativeLoaded(specCount, now);
                ProcessMetrics.prefetchTiles.increment();
                ProcessMetrics.prefetchBlocks.add(specCount);
                ProcessMetrics.prefetchBytes.add(specBytes);
            }
            return demandedBlock;
        } catch (IOException | RuntimeException | Error failure) {
            for (int i = 0; i < count; i++) {
                if ((settledMask & (1 << i)) == 0) cache.failed(new BlockKey(identity, from + i), failure);
            }
            throw failure;
        }
    }

    /** Validate demanded blocks identically whether they came with the directory or need a new read. */
    private List<DecodedBlock> readBlocks(int from, int to, byte[] openingTail) throws IOException {
        long start = from == 0 ? 0 : blockOffsets[from], end = blockOffsets[to - 1] + blockLengths[to - 1] + 4L;
        byte[] bytes;
        if (openingTail != null && start >= size - openingTail.length) {
            bytes = openingTail;
            start = size - openingTail.length;
        } else {
            bytes = read(Math.toIntExact(end - start), start).array();
        }
        if (from == 0 && !Arrays.equals(bytes, 0, 8, MAGIC, 0, 8)) throw new IOException("Invalid sorted file header");
        var blocks = new ArrayList<DecodedBlock>(to - from);
        for (int b = from; b < to; b++) {
            int offset = (int) (blockOffsets[b] - start);
            blocks.add(decodeBlock(b, Arrays.copyOfRange(bytes, offset, offset + blockLengths[b] + 4), null));
        }
        return blocks;
    }

    private DecodedBlock decodeBlock(int block, byte[] data, RunHeat speculativeHeat) throws IOException {
        int length = blockLengths[block];
        ByteBuffer bytes = ByteBuffer.wrap(data);
        if (crc(data, 0, length) != bytes.getInt(length)) throw new IOException("Sorted block checksum failed");
        int rows = bytes.getInt(length - 4), area = length - 4 - 4 * rows;
        if (rows != firstOrdinals[block + 1] - firstOrdinals[block] || area < 4L * rows) throw new IOException("Invalid sorted block");
        int[] slots = new int[rows + 1];
        for (int i = 0; i < rows; i++) slots[i] = bytes.getInt(area + 4 * i);
        slots[rows] = area;
        if (slots[0] != 0) throw new IOException("Invalid sorted row offset");
        for (int i = 0; i < rows; i++)
            if (slots[i + 1] - slots[i] < 5 || bytes.getInt(slots[i]) != slots[i + 1] - slots[i] - 4)
                throw new IOException("Invalid sorted row offset");
        Row first = decode(bytes, slots, 0);
        if (!first.key().equals(firstKeys[block]) || first.ts() != firstTimestamps[block])
            throw new IOException("Sorted block does not match its directory");
        return new DecodedBlock(block, bytes, slots, identity, speculativeHeat);
    }

    private static Row decode(ByteBuffer rows, int[] slots, int slot) throws IOException {
        int start = slots[slot] + 4, length = slots[slot + 1] - start;
        var row = rows.slice(start, length);
        Row result = RowCodec.decode(row);
        if (row.hasRemaining()) throw new IOException("Trailing sorted row bytes");
        return result;
    }

    private static int compare(String key, long ts, String otherKey, long otherTs) {
        int c = key.compareTo(otherKey);
        return c != 0 ? c : Long.compare(otherTs, ts);
    }

    /** The first row at/after a (key, descending timestamp) target, or strictly after it. */
    private long seek(Block cursor, String key, long ts, boolean after) throws IOException {
        if (key == null) return after ? count : 0;
        int low = lowerBound(key, ts, after);
        if (cursor.point && exactFence(low, key, ts))
            return firstOrdinals[low];
        return seekPredecessor(cursor, key, ts, after, low);
    }

    private boolean exactFence(int fence, String key, long ts) {
        return fence < firstKeys.length && firstTimestamps[fence] == ts && firstKeys[fence].equals(key);
    }

    private int lowerBound(String key, long ts, boolean after) {
        int low = 0, high = firstKeys.length;
        while (low < high) {
            int mid = (low + high) >>> 1;
            int c = compare(firstKeys[mid], firstTimestamps[mid], key, ts);
            if (c < 0 || c == 0 && after) low = mid + 1;
            else high = mid;
        }
        return low;
    }

    private long seekPredecessor(Block cursor, String key, long ts, boolean after, int low) throws IOException {
        if (low == 0) return 0;
        int block = low - 1, first = 1, last = (int) (firstOrdinals[low] - firstOrdinals[block]);
        while (first < last) {
            int mid = (first + last) >>> 1;
            Row row = row(cursor, block, mid);
            int c = compare(row.key(), row.ts(), key, ts);
            if (c < 0 || c == 0 && after) first = mid + 1;
            else last = mid;
        }
        return firstOrdinals[block] + first;
    }

    /** One query's point lookups on a pinned L1. The caller plans and seeks. Each read owns its claims. */
    final class Points {
        private static final int MAX_JOIN = 256 << 10;
        private final long ts;
        private final byte[] tail;
        private final Map<String, Target> keys = new LinkedHashMap<>();
        private final TreeMap<Integer, Page> pages = new TreeMap<>();

        private final class Page {
            final BlockKey key;
            DecodedBlock data;
            CompletableFuture<ReadCache.Sized> waiting;
            boolean needed, owned;

            Page(int block) {
                key = new BlockKey(identity, block);
                data = cache.block(key);
            }

            void claim() {
                if (data != null || waiting != null) return;
                waiting = cache.claim(key);
                if (waiting != null) return;
                owned = true;
                // A loader may have published and released between our probe and claim.
                DecodedBlock cached = cache.block(key);
                if (cached != null) publish(cached);
            }

            void publish(DecodedBlock block) {
                data = block;
                cache.loaded(key, block);
                owned = false;
            }
        }

        private final class Target {
            final String key;
            final int fence;
            Page predecessor;
            Page selected;
            int slot;

            Target(String key) {
                this.key = key;
                fence = lowerBound(key, ts, false);
                // Retain a resident successor even when decoding the predecessor could evict it.
                if (fence < firstKeys.length && firstKeys[fence].equals(key))
                    selected = pages.computeIfAbsent(fence, Page::new);
                if (fence > 0 && !(selected != null && firstTimestamps[fence] == ts)
                        && firstOrdinals[fence] - firstOrdinals[fence - 1] > 1) {
                    predecessor = pages.computeIfAbsent(fence - 1, Page::new);
                    predecessor.needed = true;
                } else if (selected != null) {
                    selected.needed = true;
                }
            }

            void advance() throws IOException {
                if (predecessor == null) return;
                var cursor = new Block();
                cursor.current = predecessor.data;
                long at = seekPredecessor(cursor, key, ts, false, fence);
                if (at < firstOrdinals[fence]) {
                    selected = predecessor;
                    slot = (int) (at - firstOrdinals[fence - 1]);
                } else if (selected != null) {
                    // An exhausted predecessor can only continue at a matching first key.
                    selected.needed = true;
                }
            }

            Row result() throws IOException {
                if (selected == null) return null;
                var block = selected.data;
                var row = decode(block.rows(), block.slots(), slot);
                return row.key().equals(key) ? row : null;
            }
        }

        Points(long snapshot, Opening opening) {
            ts = Math.min(snapshot, maximumTimestamp);
            tail = opening != null && opening.owner == SortedRun.this ? opening.tail : null;
        }

        // A complete resident answer needs no batch entry. Leave crossings to the normal planner.
        Row resident(String key) throws IOException {
            if (tail != null || !keys.isEmpty()) return null;
            int fence = lowerBound(key, ts, false);
            boolean exact = exactFence(fence, key, ts);
            int block = exact ? fence : fence - 1;
            if (block < 0 || !exact && firstOrdinals[block + 1] - firstOrdinals[block] == 1) return null;
            // An opening hit on a later file can evict this block before a duplicate lookup.
            DecodedBlock hit = pages.computeIfAbsent(block, Page::new).data;
            if (hit == null) return null;
            var cursor = new Block();
            cursor.current = hit;
            long ordinal = exact ? firstOrdinals[block] : seekPredecessor(cursor, key, ts, false, fence);
            if (ordinal == firstOrdinals[block + 1]) return null;
            var row = row(cursor, block, (int) (ordinal - firstOrdinals[block]));
            return row.key().equals(key) ? row : null;
        }

        void add(String key) throws IOException {
            var target = keys.computeIfAbsent(key, Target::new);
            var page = target.predecessor == null ? target.selected : target.predecessor;
            // Serve complete opening hits before moving on to a different file.
            if (page != null && page.data == null && covered(page.key.number())) {
                int i = page.key.number();
                load(i, i + 1);
            }
        }

        Row result(String key) throws IOException { return keys.get(key).result(); }

        private long start(int block) { return block == 0 ? 0 : blockOffsets[block]; }

        private boolean covered(int block) {
            return tail != null && start(block) >= size - tail.length;
        }

        private void schedule(List<PointIO.Read> reads) throws IOException {
            int assigned = 0;
            for (var page : pages.values()) {
                int first = page.key.number();
                if (first < assigned || !page.needed || page.data != null || page.waiting != null) continue;
                if (covered(first)) {
                    load(first, first + 1);
                    continue;
                }
                int end = first + 1;
                while (true) {
                    Page next = pages.get(end);
                    if (next == null || !next.needed || next.data != null || next.waiting != null || covered(end)
                            || blockOffsets[end] + blockLengths[end] + 4L - start(first) > MAX_JOIN) break;
                    end++;
                }
                int limit = end;
                reads.add(() -> load(first, limit));
                assigned = limit;
            }
        }

        // Claim only at execution. A queued or cancelled range must never block another query.
        private void load(int first, int end) throws IOException {
            try {
                while (first < end) {
                    Page page = pages.get(first);
                    page.claim();
                    if (!page.owned) {
                        first++;
                        continue;
                    }
                    int to = first + 1;
                    while (to < end) {
                        Page neighbour = pages.get(to);
                        neighbour.claim();
                        if (!neighbour.owned) break;
                        to++;
                    }
                    var loaded = readBlocks(first, to, tail);
                    for (int i = first; i < to; i++) pages.get(i).publish(loaded.get(i - first));
                    first = to;
                }
            } catch (IOException | RuntimeException | Error failure) {
                for (int i = first; i < end; i++) {
                    var page = pages.get(i);
                    if (page.owned) cache.failed(page.key, failure);
                }
                throw failure;
            }
        }
    }

    static void resolve(Collection<Points> files, long deadline) throws IOException {
        boolean pending = false;
        for (var file : files) if (!file.keys.isEmpty()) pending = true;
        if (!pending) {
            PointIO.check(deadline);
            return;
        }
        readPoints(files, deadline);
        for (var file : files) for (var key : file.keys.values()) key.advance();
        readPoints(files, deadline);
    }

    private static void readPoints(Collection<Points> files, long deadline) throws IOException {
        PointIO.check(deadline);
        var reads = new ArrayList<PointIO.Read>();
        for (var file : files) file.schedule(reads);
        PointIO.run(reads, deadline);
        // All our claims are complete before waiting on others, including overlapping reversed batches.
        for (var file : files) for (var page : file.pages.values()) {
            if (page.data == null && page.waiting != null)
                page.data = (DecodedBlock) PointIO.await(page.waiting, deadline);
        }
    }

    /** The block in which a (key, descending timestamp) target falls, from the directory alone. */
    private int blockOf(String key, long ts) {
        int low = 0, high = firstKeys.length;
        while (low < high) {
            int mid = (low + high) >>> 1;
            if (compare(firstKeys[mid], firstTimestamps[mid], key, ts) <= 0) low = mid + 1;
            else high = mid;
        }
        return Math.max(0, low - 1);
    }

    /** A cursor whose first read covers the blocks that a scan's bounds and limit can reach. */
    private Block cursor(String lower, String upper, boolean descending, long limit) {
        var cursor = new Block();
        cursor.descending = descending;
        if (firstKeys.length == 0) return cursor;
        int first = lower == null ? 0 : blockOf(lower, Long.MAX_VALUE);
        int last = upper == null ? firstKeys.length - 1 : blockOf(upper, 0);
        double blocks = last - first + 1;
        if (limit > 0) blocks = Math.min(blocks, Math.ceil(limit * (double) firstKeys.length / Math.max(1, count)) + 1);
        cursor.initial = (int) Math.max(1, Math.min(readAheadBlocks, blocks));
        return cursor;
    }

    Rows rows(String lower, boolean lowerInclusive, String upper, boolean upperInclusive,
              boolean descending) throws IOException {
        return rows(lower, lowerInclusive, upper, upperInclusive, descending, 0);
    }

    /** Rows in key order between optional bounds; the far bound is checked per row, so it costs no seek. */
    private Rows rows(String lower, boolean lowerInclusive, String upper, boolean upperInclusive,
                      boolean descending, long limit) throws IOException {
        var cursor = cursor(lower, upper, descending, limit);
        if (!descending) {
            long first = seek(cursor, lower, lowerInclusive ? Long.MAX_VALUE : 0, lower != null && !lowerInclusive);
            return new Rows() {
                long current = first;
                public Row next() throws IOException {
                    if (current >= count) return null;
                    Row row = row(cursor, current);
                    if (!atOrBefore(row.key(), upper, upperInclusive)) {
                        current = count;
                        return null;
                    }
                    current++;
                    return row;
                }
            };
        }
        long last = seek(cursor, upper, upperInclusive ? 0 : Long.MAX_VALUE, upper == null || upperInclusive) - 1;
        return new Rows() {
            long current = last;
            public Row next() throws IOException {
                if (current < 0) return null;
                Row row = row(cursor, current);
                if (!atOrAfter(row.key(), lower, lowerInclusive)) {
                    current = -1;
                    return null;
                }
                current--;
                return row;
            }
        };
    }

    private static boolean atOrBefore(String key, String upper, boolean inclusive) {
        if (upper == null) return true;
        int c = key.compareTo(upper);
        return c < 0 || c == 0 && inclusive;
    }

    private static boolean atOrAfter(String key, String lower, boolean inclusive) {
        if (lower == null) return true;
        int c = key.compareTo(lower);
        return c > 0 || c == 0 && inclusive;
    }

    /** One candidate per logical key, including tombstones; seek over both newer and older history. */
    Rows visible(Protocol.Scan scan, long ts) throws IOException {
        return visible(scan, ts, null);
    }

    Rows visible(Protocol.Scan scan, long ts, Opening opening) throws IOException {
        if (ts < minimumTimestamp) return () -> null;
        if (scan.point()) {
            var cursor = new Block();
            cursor.point = opening != null;
            cursor.pointLookup = true;
            if (opening != null && opening.owner == this) cursor.openingTail = opening.tail;
            long ordinal = seek(cursor, scan.lower(), cursor.point ? Math.min(ts, maximumTimestamp) : ts, false);
            return new Rows() {
                boolean returned;
                public Row next() throws IOException {
                    if (returned || ordinal >= count) return null;
                    returned = true;
                    var candidate = row(cursor, ordinal);
                    return candidate.key().equals(scan.lower()) ? candidate : null;
                }
            };
        }
        // A run containing one timestamp has at most one version per key.
        if (minimumTimestamp == maximumTimestamp)
            return rows(scan.lower(), scan.lowerInclusive(), scan.upper(), scan.upperInclusive(), scan.descending(), scan.limit());
        var cursor = cursor(scan.lower(), scan.upper(), scan.descending(), scan.limit());
        if (!scan.descending()) {
            long first = seek(cursor, scan.lower(), scan.lowerInclusive() ? Long.MAX_VALUE : 0,
                    scan.lower() != null && !scan.lowerInclusive());
            return new Rows() {
                long current = first;
                public Row next() throws IOException {
                    while (current < count) {
                        String key = row(cursor, current).key();
                        if (!atOrBefore(key, scan.upper(), scan.upperInclusive())) {
                            current = count;
                            return null;
                        }
                        long at = seek(cursor, key, ts, false);
                        Row candidate = at < count ? row(cursor, at) : null;
                        current = seek(cursor, key, 0, true);
                        if (candidate != null && candidate.key().equals(key)) return candidate;
                    }
                    return null;
                }
            };
        }
        long last = seek(cursor, scan.upper(), scan.upperInclusive() ? 0 : Long.MAX_VALUE,
                scan.upper() == null || scan.upperInclusive()) - 1;
        return new Rows() {
            long current = last;
            public Row next() throws IOException {
                while (current >= 0) {
                    String key = row(cursor, current).key();
                    if (!atOrAfter(key, scan.lower(), scan.lowerInclusive())) {
                        current = -1;
                        return null;
                    }
                    long at = seek(cursor, key, ts, false);
                    Row candidate = at < count ? row(cursor, at) : null;
                    current = seek(cursor, key, Long.MAX_VALUE, false) - 1;
                    if (candidate != null && candidate.key().equals(key)) return candidate;
                }
                return null;
            }
        };
    }

    static Rows merge(List<Rows> inputs, boolean descending) throws IOException {
        record Item(Row row, Rows source) {}
        Comparator<Item> order = Comparator.comparing(Item::row);
        var queue = new PriorityQueue<>(descending ? order.reversed() : order);
        for (Rows source : inputs) {
            Row row = source.next();
            if (row != null) queue.add(new Item(row, source));
        }
        return () -> {
            if (queue.isEmpty()) return null;
            Item result = queue.remove();
            Row next = result.source().next();
            if (next != null) queue.add(new Item(next, result.source()));
            return result.row();
        };
    }

    /** Writes and forces a new file; {@code keys} is a count estimate for sizing the Bloom filter. */
    static Written writeFile(Path path, Rows rows, long keys) throws IOException {
        return writeFile(path, rows, keys, true);
    }

    /** Writes an ephemeral scratch SST (e.g. local staging before S3 PUT+HEAD) without a local fsync. */
    static Written writeScratchFile(Path path, Rows rows, long keys) throws IOException {
        return writeFile(path, rows, keys, false);
    }

    private static Written writeFile(Path path, Rows rows, long keys, boolean force) throws IOException {
        try (var channel = FileChannel.open(path, CREATE_NEW, WRITE)) {
            var data = write(channel, rows, keys, 1 << 20);
            if (channel.position() != data.bytes()) throw new IOException("Incomplete sorted file output");
            if (force) channel.force(true);
            return data;
        }
    }

    record Written(long bytes, long logicalBytes, Bounds bounds, long minTs, long maxTs, int tailBytes) {}

    /** Formats one independent, seekable run at the current channel position. */
    private static Written write(FileChannel channel, Rows rows, long keys, int bufferSize) throws IOException {
        String lower = null, upper = null;
        long[] bloom = new long[8 * (int) Math.min(1L << 25, Math.max(1, (Math.max(1, keys) * BLOOM_BITS_PER_KEY + 511) / 512))];
        // shortcut: the block directory is held in memory while writing; spool it before multi-GiB files.
        var directory = new java.io.ByteArrayOutputStream();
        var entries = new DataOutputStream(directory);
        entries.writeInt(0); // block count, patched below
        int blocks = 0;
        long minimumTimestamp = Long.MAX_VALUE, maximumTimestamp = 0;
        long logicalBytes = 0;
        var output = new DataOutputStream(new BufferedOutputStream(Channels.newOutputStream(channel), bufferSize));
        output.write(MAGIC);
        long offset = 8;
        var block = new java.io.ByteArrayOutputStream();
        var blockOutput = new DataOutputStream(block);
        var slots = new ArrayList<Integer>();
        Row previous = null, first = null;
        for (Row row = rows.next(); ; row = rows.next()) {
            if (first != null && (row == null || block.size() >= BLOCK_BYTES)) {
                for (int slot : slots) blockOutput.writeInt(slot);
                blockOutput.writeInt(slots.size());
                byte[] payload = block.toByteArray();
                output.write(payload);
                output.writeInt(crc(payload, 0, payload.length));
                entries.writeLong(offset);
                entries.writeInt(payload.length);
                entries.writeInt(slots.size());
                text(entries, first.key());
                entries.writeLong(first.ts());
                offset += payload.length + 4L;
                blocks++;
                block.reset();
                slots.clear();
                first = null;
            }
            if (row == null) break;
            if (previous != null && previous.compareTo(row) >= 0) throw new IOException("Unordered or duplicate sorted row");
            minimumTimestamp = Math.min(minimumTimestamp, row.ts());
            maximumTimestamp = Math.max(maximumTimestamp, row.ts());
            if (lower == null) lower = row.key();
            upper = row.key();
            byte[] payload = RowCodec.encode(row);
            if (previous == null || !previous.key().equals(row.key()))
                add(bloom, hash(row.key()));
            if (first == null) first = row;
            slots.add(block.size());
            blockOutput.writeInt(payload.length);
            blockOutput.write(payload);
            logicalBytes += payload.length;
            previous = row;
        }
        entries.writeLong(lower == null ? 0 : minimumTimestamp);
        entries.writeLong(maximumTimestamp);
        entries.writeInt(bloom.length);
        for (long word : bloom) entries.writeLong(word);
        byte[] all = directory.toByteArray();
        ByteBuffer.wrap(all).putInt(blocks);
        output.write(all);
        output.writeLong(offset);
        output.writeInt(all.length);
        output.writeInt(crc(all, 0, all.length));
        output.write(MAGIC);
        output.flush();
        return new Written(offset + all.length + 24, logicalBytes, new Bounds(lower, upper), minimumTimestamp, maximumTimestamp,
                all.length + 24);
    }

    static void add(long[] bloom, long hash) {
        int base = block(bloom, hash);
        for (int i = 0; i < BLOOM_PROBES; i++) {
            int bit = probe(hash, i);
            bloom[base + (bit >>> 6)] |= 1L << bit;
        }
    }

    /** FNV-1a with a murmur3 finalizer; persisted in files, so it must not depend on String.hashCode. */
    static long hash(String key) {
        long h = 0xcbf29ce484222325L;
        for (int i = 0; i < key.length(); i++) h = (h ^ key.charAt(i)) * 0x100000001b3L;
        h ^= h >>> 33; h *= 0xff51afd7ed558ccdL; h ^= h >>> 33; h *= 0xc4ceb9fe1a85ec53L;
        return h ^ h >>> 33;
    }

    private static void text(DataOutputStream output, String value) throws IOException {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        output.writeInt(bytes.length);
        output.write(bytes);
    }

    private static String text(ByteBuffer input) {
        int length = input.getInt();
        if (length < 0 || length > input.remaining()) throw new IllegalArgumentException("Invalid sorted directory text");
        String value = new String(input.array(), input.position(), length, StandardCharsets.UTF_8);
        input.position(input.position() + length);
        return value;
    }

    private ByteBuffer read(int length, long offset) throws IOException {
        if (length < 0 || offset < 0 || offset > size - length)
            throw new IOException("Sorted read outside file bounds");
        ByteBuffer bytes = input.read(length, offset);
        if (bytes == null) throw new IOException("Missing sorted read response");
        if (bytes.remaining() != length) throw new EOFException("Incorrect sorted read length");
        if (!bytes.hasArray() || bytes.arrayOffset() != 0 || bytes.position() != 0 || bytes.array().length != length) {
            byte[] copy = new byte[length];
            bytes.get(copy);
            return ByteBuffer.wrap(copy);
        }
        return bytes.order(java.nio.ByteOrder.BIG_ENDIAN);
    }

    private static int crc(byte[] bytes, int offset, int length) {
        var crc = new CRC32C();
        crc.update(bytes, offset, length);
        return (int) crc.getValue();
    }

    static void closeAll(List<SortedRun> runs) throws IOException {
        IOException first = null;
        for (var run : runs) try { run.close(); } catch (IOException e) {
            if (first == null) first = e; else first.addSuppressed(e);
        }
        if (first != null) throw first;
    }

    @Override public long weight() { return weight; }

    @Override public ReadCache.Kind kind() { return ReadCache.Kind.SST; }

    @Override public void close() throws IOException { input.close(); }
}
