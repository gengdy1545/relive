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
import java.util.Comparator;
import java.util.List;
import java.util.PriorityQueue;
import java.util.zip.CRC32C;

import static java.nio.file.StandardOpenOption.*;

/** Immutable ordered records in checksummed blocks, with a sparse block directory and a Bloom filter. */
final class SortedRun implements AutoCloseable {
    private static final byte[] MAGIC = "RELVTSB\n".getBytes(StandardCharsets.US_ASCII);
    record Row(String key, long ts, String value) implements Comparable<Row> {
        Row { new Protocol.Mutation(key, ts, value); }
        @Override public int compareTo(Row other) {
            int c = key.compareTo(other.key);
            return c == 0 ? Long.compare(other.ts, ts) : c;
        }
        long charge() { return 192L + 2L * (key.length() + (value == null ? 0 : value.length())); }
    }

    @FunctionalInterface interface Rows { Row next() throws IOException; }
    interface Input extends AutoCloseable {
        long size() throws IOException;
        ByteBuffer read(int length, long offset) throws IOException;
        @Override void close() throws IOException;
    }
    private static final int BLOCK_BYTES = 16 * 1024, BLOOM_BITS_PER_KEY = 32, BLOOM_PROBES = 11;
    /** Compaction read window; COS range GETs cost ~180 ms each from this host, so 1 MiB capped reads at ~5.6 MB/s. */
    private static final int SEQUENTIAL_BYTES = 8 << 20;
    private final Input input;
    private final BlockCache blocks;
    private final Object cacheFile = new Object();
    private final long size;
    // Block directory and Bloom filter are cached; row blocks are read from their storage on demand.
    private final long[] blockOffsets, firstOrdinals, bloom;
    private final int[] blockLengths;
    private final String[] firstKeys;
    private final long[] firstTimestamps;
    private final long count;
    private final long minimumTimestamp, maximumTimestamp;
    // Owners and active readers; the input closes when the last one releases.
    private final java.util.concurrent.atomic.AtomicInteger references = new java.util.concurrent.atomic.AtomicInteger(1);
    final java.util.concurrent.atomic.AtomicLong bytesRead = new java.util.concurrent.atomic.AtomicLong();

    /** A cursor retains two blocks because timestamp seeks can revisit the preceding block boundary. */
    private static final class Block {
        DecodedBlock current, previous;
        final boolean sequential;
        byte[] window;
        long windowOffset;
        Block(boolean sequential) { this.sequential = sequential; }
    }
    private record DecodedBlock(int number, ByteBuffer rows, int[] slots) {}

    /** Immutable validated bytes only; file tokens cannot alias another open file or retain its input. */
    static final class BlockCache {
        private record Key(Object file, int block) {}
        private final java.util.LinkedHashMap<Key, byte[]> entries = new java.util.LinkedHashMap<>(16, .75f, true);
        private final long limit;
        private long charge, hits, misses, evictions;

        BlockCache(long limit) {
            if (limit < 0 || limit > (64L << 20)) throw new IllegalArgumentException("Block cache charge limit must be 0..64 MiB");
            this.limit = limit;
        }
        synchronized byte[] get(Object file, int block) {
            byte[] bytes = entries.get(new Key(file, block));
            if (bytes == null) misses++; else hits++;
            return bytes;
        }
        synchronized void put(Object file, int block, byte[] bytes) {
            long added = bytes.length + 128L;
            var key = new Key(file, block);
            if (added > limit || entries.containsKey(key)) return;
            while (charge + added > limit) {
                var oldest = entries.entrySet().iterator();
                charge -= oldest.next().getValue().length + 128L;
                oldest.remove();
                evictions++;
            }
            entries.put(key, bytes);
            charge += added;
        }
        synchronized java.util.Map<String, Long> stats() {
            return java.util.Map.of("limitBytes", limit, "chargeBytes", charge, "entries", (long) entries.size(),
                    "hits", hits, "misses", misses, "evictions", evictions);
        }
        synchronized void clear() { entries.clear(); charge = 0; }
    }

    SortedRun(Path path) throws IOException {
        this(path, null);
    }

    SortedRun(Path path, BlockCache blocks) throws IOException { this(new FileInput(path), blocks); }

    SortedRun(Input input) throws IOException {
        this(input, null);
    }

    SortedRun(Input input, BlockCache sharedBlocks) throws IOException {
        this.input = input;
        this.blocks = sharedBlocks;
        try {
            size = input.size();
            if (size < 32 || !Arrays.equals(read(8, 0).array(), MAGIC)) throw new IOException("Invalid sorted file header");
            ByteBuffer footer = read(24, size - 24);
            long directory = footer.getLong();
            int length = footer.getInt(), checksum = footer.getInt();
            byte[] marker = new byte[8];
            footer.get(marker);
            if (!Arrays.equals(marker, MAGIC) || directory < 8 || length < 16 || directory + length != size - 24)
                throw new IOException("Invalid sorted file footer");
            ByteBuffer bytes = read(length, directory);
            if (crc(bytes.array(), 0, length) != checksum) throw new IOException("Sorted file directory checksum failed");
            int blocks = bytes.getInt();
            if (blocks < 0 || blocks > length / 20) throw new IOException("Invalid sorted block count");
            blockOffsets = new long[blocks];
            blockLengths = new int[blocks];
            firstOrdinals = new long[blocks + 1];
            firstTimestamps = new long[blocks];
            firstKeys = new String[blocks];
            long end = 8;
            for (int b = 0; b < blocks; b++) {
                blockOffsets[b] = bytes.getLong();
                blockLengths[b] = bytes.getInt();
                int rows = bytes.getInt();
                if (blockOffsets[b] != end || blockLengths[b] < 12 || blockLengths[b] > Protocol.MAX_BYTES + 2 * BLOCK_BYTES || rows < 1)
                    throw new IOException("Invalid sorted block directory");
                end += blockLengths[b] + 4L;
                firstOrdinals[b + 1] = firstOrdinals[b] + rows;
                firstKeys[b] = text(bytes);
                firstTimestamps[b] = bytes.getLong();
                new Row(firstKeys[b], firstTimestamps[b], null);
                if (b > 0 && compare(firstKeys[b - 1], firstTimestamps[b - 1], firstKeys[b], firstTimestamps[b]) >= 0)
                    throw new IOException("Unordered sorted block directory");
            }
            if (end != directory) throw new IOException("Sorted blocks do not reach the directory");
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
            bloom = new long[words];
            bytes.asLongBuffer().get(bloom);
        } catch (IOException | RuntimeException error) {
            try { input.close(); } catch (IOException close) { error.addSuppressed(close); }
            throw error instanceof IOException io ? io : new IOException("Invalid sorted file directory", error);
        }
    }

    private static final class FileInput implements Input {
        private final FileChannel channel;
        FileInput(Path path) throws IOException { channel = FileChannel.open(path, READ); }
        public long size() throws IOException { return channel.size(); }
        public ByteBuffer read(int length, long offset) throws IOException {
            ByteBuffer bytes = ByteBuffer.allocate(length);
            while (bytes.hasRemaining()) {
                int n = channel.read(bytes, offset + bytes.position());
                if (n < 0) throw new EOFException("Incomplete sorted file");
                if (n == 0) throw new IOException("Sorted file read made no progress");
            }
            return bytes.flip();
        }
        public void close() throws IOException { channel.close(); }
    }

    long count() { return count; }

    /** Bounds cover every stored version, including tombstones; they do not prove source commit coverage. */
    boolean mayContainVersion(long ts) { return count != 0 && ts >= minimumTimestamp && ts <= maximumTimestamp; }

    /** False only when no version of this key is in the file. */
    boolean mayContain(String key) { return mayContain(hash(key)); }

    /** As {@link #mayContain(String)} with {@link #hash}, so one lookup hashes its key once. */
    boolean mayContain(long hash) {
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

    private Row row(Block cache, long ordinal) throws IOException {
        int found = Arrays.binarySearch(firstOrdinals, ordinal), block = found >= 0 ? found : -found - 2;
        return row(cache, block, (int) (ordinal - firstOrdinals[block]));
    }

    private Row row(Block cache, int block, int slot) throws IOException {
        if (cache.current == null || block != cache.current.number()) {
            var previous = cache.current;
            cache.current = cache.previous != null && cache.previous.number() == block ? cache.previous : block(block, cache);
            cache.previous = previous;
        }
        return decode(cache.current.rows(), cache.current.slots(), slot);
    }

    private DecodedBlock block(int block, Block cache) throws IOException {
        int length = blockLengths[block];
        long offset = blockOffsets[block];
        byte[] shared = cache.sequential || blocks == null ? null : blocks.get(cacheFile, block);
        ByteBuffer bytes;
        if (shared != null) bytes = ByteBuffer.wrap(shared);
        else if (!cache.sequential || length + 4 > SEQUENTIAL_BYTES) bytes = read(length + 4, offset);
        else {
            if (cache.window == null || offset < cache.windowOffset
                    || offset + length + 4 > cache.windowOffset + cache.window.length) {
                int last = block;
                while (last + 1 < blockOffsets.length
                        && blockOffsets[last + 1] + blockLengths[last + 1] + 4 - offset <= SEQUENTIAL_BYTES) last++;
                int span = Math.toIntExact(blockOffsets[last] + blockLengths[last] + 4 - offset);
                cache.window = read(span, offset).array();
                cache.windowOffset = offset;
            }
            int at = Math.toIntExact(offset - cache.windowOffset);
            bytes = ByteBuffer.wrap(Arrays.copyOfRange(cache.window, at, at + length + 4));
        }
        if (crc(bytes.array(), 0, length) != bytes.getInt(length)) throw new IOException("Sorted block checksum failed");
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
        if (shared == null && !cache.sequential && blocks != null) blocks.put(cacheFile, block, bytes.array());
        return new DecodedBlock(block, bytes, slots);
    }

    private static Row decode(ByteBuffer rows, int[] slots, int slot) throws IOException {
        int start = slots[slot] + 4, length = slots[slot + 1] - start;
        try {
            Row result = Protocol.decode(new String(rows.array(), start, length, StandardCharsets.UTF_8), Row.class);
            if (result == null) throw new IllegalArgumentException("Missing sorted row");
            return result;
        } catch (RuntimeException error) {
            throw new IOException("Invalid sorted row", error);
        }
    }

    private static int compare(String key, long ts, String otherKey, long otherTs) {
        int c = key.compareTo(otherKey);
        return c != 0 ? c : Long.compare(otherTs, ts);
    }

    /** The first row at/after a (key, descending timestamp) target, or strictly after it. */
    private long seek(Block cache, String key, long ts, boolean after) throws IOException {
        if (key == null) return after ? count : 0;
        int low = 0, high = firstKeys.length;
        while (low < high) {
            int mid = (low + high) >>> 1;
            int c = compare(firstKeys[mid], firstTimestamps[mid], key, ts);
            if (c < 0 || c == 0 && after) low = mid + 1;
            else high = mid;
        }
        if (low == 0) return 0;
        int block = low - 1, first = 1, last = (int) (firstOrdinals[low] - firstOrdinals[block]);
        while (first < last) {
            int mid = (first + last) >>> 1;
            Row row = row(cache, block, mid);
            int c = compare(row.key(), row.ts(), key, ts);
            if (c < 0 || c == 0 && after) first = mid + 1;
            else last = mid;
        }
        return firstOrdinals[block] + first;
    }

    Rows rows(String lower, boolean lowerInclusive, String upper, boolean upperInclusive,
              boolean descending) throws IOException {
        var cache = new Block(false);
        long begin = seek(cache, lower, lowerInclusive ? Long.MAX_VALUE : 0, lower != null && !lowerInclusive);
        long end = seek(cache, upper, upperInclusive ? 0 : Long.MAX_VALUE, upper == null || upperInclusive);
        return cursor(cache, begin, end, descending);
    }

    /** One candidate per logical key, including tombstones; seek over both newer and older history. */
    Rows visible(Protocol.Scan scan, long ts) throws IOException {
        if (ts < minimumTimestamp) return () -> null;
        var cache = new Block(false);
        long begin = seek(cache, scan.lower(), scan.lowerInclusive() ? Long.MAX_VALUE : 0,
                scan.lower() != null && !scan.lowerInclusive());
        long end = seek(cache, scan.upper(), scan.upperInclusive() ? 0 : Long.MAX_VALUE,
                scan.upper() == null || scan.upperInclusive());
        return new Rows() {
            long current = scan.descending() ? end - 1 : begin;
            public Row next() throws IOException {
                while (current >= begin && current < end) {
                    String key = row(cache, current).key();
                    long at = seek(cache, key, ts, false);
                    Row candidate = at < end ? row(cache, at) : null;
                    current = scan.descending() ? seek(cache, key, Long.MAX_VALUE, false) - 1
                            : seek(cache, key, 0, true);
                    if (candidate != null && candidate.key().equals(key)) return candidate;
                }
                return null;
            }
        };
    }

    Rows all() { return cursor(new Block(true), 0, count, false); }

    /** Sequential compaction cursor over whole keys in [lower, upper); a null bound is open. */
    Rows range(String lower, String upper) throws IOException {
        var seeking = new Block(false);
        return cursor(new Block(true), seek(seeking, lower, Long.MAX_VALUE, false),
                seek(seeking, upper, Long.MAX_VALUE, upper == null), false);
    }

    private Rows cursor(Block cache, long begin, long end, boolean descending) {
        return new Rows() {
            long current = descending ? end - 1 : begin;
            public Row next() throws IOException {
                if (current < begin || current >= end) return null;
                Row result = row(cache, current);
                current += descending ? -1 : 1;
                return result;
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

    /** Rows that can hand one row back, so a split file ends before it. */
    static final class Peeking implements Rows {
        private final Rows source;
        private Row held;
        Peeking(Rows source) { this.source = source; }
        Row peek() throws IOException { if (held == null) held = source.next(); return held; }
        public Row next() throws IOException { Row row = peek(); held = null; return row; }
        void push(Row row) { held = row; }
    }

    static Layout.Run write(Path path, Rows rows, long keys, int level) throws IOException {
        return write(path, new Peeking(rows), keys, level, 0);
    }

    /**
     * Writes rows in blocks; {@code keys} is a count estimate for sizing the Bloom filter. With a
     * positive {@code splitBytes}, the file ends at the first new key after that size; the rest stays in {@code rows}.
     */
    static Layout.Run write(Path path, Peeking rows, long keys, int level, long splitBytes) throws IOException {
        String lower = null, upper = null;
        long[] bloom = new long[8 * (int) Math.min(1L << 25, Math.max(1, (Math.max(1, keys) * BLOOM_BITS_PER_KEY + 511) / 512))];
        // shortcut: the block directory is held in memory while writing; spool it before multi-GiB files.
        var directory = new java.io.ByteArrayOutputStream();
        var entries = new DataOutputStream(directory);
        entries.writeInt(0); // block count, patched below
        int blocks = 0;
        long minimumTimestamp = Long.MAX_VALUE, maximumTimestamp = 0;
        try (var channel = FileChannel.open(path, CREATE_NEW, WRITE);
             var output = new DataOutputStream(new BufferedOutputStream(Channels.newOutputStream(channel), 1 << 20))) {
            output.write(MAGIC);
            long offset = 8;
            var block = new java.io.ByteArrayOutputStream();
            var blockOutput = new DataOutputStream(block);
            var slots = new ArrayList<Integer>();
            Row previous = null, first = null;
            for (Row row = rows.next(); ; row = rows.next()) {
                if (row != null && splitBytes > 0 && previous != null && offset + block.size() >= splitBytes
                        && !previous.key().equals(row.key())) {
                    rows.push(row);
                    row = null;
                }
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
                byte[] payload = Protocol.JSON.toJson(row).getBytes(StandardCharsets.UTF_8);
                if (payload.length > Protocol.MAX_BYTES) throw new IOException("Sorted row too large");
                if (previous == null || !previous.key().equals(row.key()))
                    add(bloom, hash(row.key()));
                if (first == null) first = row;
                slots.add(block.size());
                blockOutput.writeInt(payload.length);
                blockOutput.write(payload);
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
            channel.force(true);
        }
        return new Layout.Run(path.getFileName().toString(), level, java.nio.file.Files.size(path), new Layout.Bounds(lower, upper));
    }

    private static void add(long[] bloom, long hash) {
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
        bytesRead.addAndGet(bytes.remaining());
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

    /** Pins the open file for one reader; false once it has closed. */
    boolean retain() {
        for (int current = references.get(); current > 0; current = references.get())
            if (references.compareAndSet(current, current + 1)) return true;
        return false;
    }

    /** Releases one owner or reader reference. */
    @Override public void close() throws IOException {
        if (references.decrementAndGet() == 0) input.close();
    }
}
