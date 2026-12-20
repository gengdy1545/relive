package org.relive;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.function.BiConsumer;

/**
 * Process-local point index for a validated segment prefix. Retains packed wire bytes and
 * offsets, one Bloom filter per block. No new storage format or publication protocol.
 * The version table detects conflicts even for keys no query has requested.
 * SegmentView serializes updates and protects lookups from concurrent appends.
 */
final class SegmentPointIndex {
    private static final int SHIFT = 10;
    static final int ROWS = 1 << SHIFT;
    private static final int MASK = ROWS - 1;
    private static final HexFormat HEX = HexFormat.of();

    private static final class Block {
        // One owned buffer per record, shared by all of its rows (including across blocks).
        final ByteBuffer[] records = new ByteBuffer[ROWS];
        final int[] offsets = new int[ROWS], hashes = new int[ROWS];
        final long[] starts = new long[ROWS], bloom = new long[ROWS / 4];
        long minTs = Long.MAX_VALUE, maxTs = -1;
        int count;

        // Three probes in the same 64-bit word. False positives still compare the full key.
        private static long bits(int hash) {
            return (1L << hash) | (1L << (hash >>> 6)) | (1L << (hash >>> 12));
        }

        void add(ByteBuffer record, int offset, int hash, long start, long ts) {
            records[count] = record;
            offsets[count] = offset;
            hashes[count] = hash;
            starts[count++] = start;
            minTs = Math.min(minTs, ts);
            maxTs = Math.max(maxTs, ts);
            bloom[(hash >>> 18) & (bloom.length - 1)] |= bits(hash);
        }

        boolean mayContain(int hash) {
            long bits = bits(hash);
            return (bloom[(hash >>> 18) & (bloom.length - 1)] & bits) == bits;
        }

        boolean matches(int i, byte[] key, int from, int length) {
            int off = offsets[i];
            ByteBuffer record = records[i];
            return record.getInt(off) == length &&
                    Arrays.equals(record.array(), off + 4, off + 4 + length, key, from, from + length);
        }

        long ts(int i) {
            int off = offsets[i];
            return records[i].getLong(off + 4 + records[i].getInt(off));
        }

        SortedRun.Row row(int i) {
            int off = offsets[i];
            ByteBuffer record = records[i];
            int end = off + 4 + record.getInt(off);
            int size = record.getInt(end + 8);
            ProcessMetrics.materializedRows.increment();
            return new SortedRun.Row(HEX.formatHex(record.array(), off + 4, end), record.getLong(end),
                    size < 0 ? null : HEX.formatHex(record.array(), end + 12, end + 12 + size));
        }
    }

    private final ArrayList<Block> blocks = new ArrayList<>();
    // Open addressing, zero = empty, other entries are 1-based row ordinals.
    private int[] versions = new int[128];
    private int size;
    private long bytes;

    long weight() {
        // Include backing arrays and headers, allow for 8-byte references without compressed oops.
        return bytes + 4L * versions.length + blocks.size() * (26L * ROWS + 256);
    }

    private static int mix(int value) {
        value ^= value >>> 16;
        value *= 0x7feb352d;
        value ^= value >>> 15;
        value *= 0x846ca68b;
        return value ^ (value >>> 16);
    }

    private static int hash(byte[] key, int from, int length) {
        int h = 0x811c9dc5;
        for (int i = from; i < from + length; i++) h = (h ^ (key[i] & 255)) * 0x01000193;
        return mix(h);
    }

    private int slot(int hash, long ts) {
        return mix(hash ^ Long.hashCode(ts)) & (versions.length - 1);
    }

    private void rehash(int capacity) {
        versions = new int[capacity];
        for (int j = 0; j < size; j++) {
            Block b = blocks.get(j >>> SHIFT);
            int i = j & MASK;
            int s = slot(b.hashes[i], b.ts(i));
            while (versions[s] != 0) s = (s + 1) & (versions.length - 1);
            versions[s] = j + 1;
        }
    }

    /** Called only for complete records whose framing, CRC and every row were checked. */
    void append(byte[] data, int from, int end, long start) throws SegmentView.Conflict {
        // Do not retain unrelated bytes from a large tail or an incomplete successor.
        byte[] body = Arrays.copyOfRange(data, from + 8, end - 4);
        int before = size;
        try {
            insert(body, start);
        } catch (SegmentView.Conflict conflict) {
            // A conflicting record cannot make a partial prefix visible, even on a later retry.
            // Stale Bloom bits and timestamp bounds only cause additional exact checks.
            while (size > before) {
                Block b = blocks.get(--size >>> SHIFT);
                b.records[--b.count] = null;
                if (b.count == 0) blocks.remove(blocks.size() - 1);
            }
            rehash(versions.length);
            throw conflict;
        }
        if (size != before) bytes += body.length + 96L;
    }

    private void insert(byte[] body, long start) throws SegmentView.Conflict {
        ByteBuffer record = ByteBuffer.wrap(body);
        for (int off = 0; off < body.length;) {
            int length = record.getInt(off);
            int key = off + 4;
            long ts = record.getLong(key + length);
            int value = key + length + 8;
            int next = value + 4 + Math.max(0, record.getInt(value));
            int hash = hash(body, key, length);
            if (size * 3 >= versions.length * 2) rehash(versions.length * 2);
            int s = slot(hash, ts);
            while (versions[s] != 0) {
                int j = versions[s] - 1;
                Block b = blocks.get(j >>> SHIFT);
                int i = j & MASK;
                if (b.hashes[i] == hash && b.ts(i) == ts && b.matches(i, body, key, length)) {
                    ByteBuffer previous = b.records[i];
                    int v = b.offsets[i] + 12 + length;
                    int last = v + 4 + Math.max(0, previous.getInt(v));
                    if (!Arrays.equals(previous.array(), v, last, body, value, next))
                        throw new SegmentView.Conflict("Segment holds different values of one version");
                    break;
                }
                s = (s + 1) & (versions.length - 1);
            }
            if (versions[s] == 0) {
                if ((size & MASK) == 0) blocks.add(new Block());
                blocks.get(size >>> SHIFT).add(record, off, hash, start, ts);
                versions[s] = ++size;
            }
            off = next;
        }
    }

    SortedRun.Row newest(String key, long ts, long bound) {
        if (size == 0) return null;
        byte[] target = HEX.parseHex(key);
        int hash = hash(target, 0, target.length);
        long bestTs = -1;
        Block best = null;
        int index = -1;
        int checked = 0, skipped = 0;
        for (int n = blocks.size() - 1; n >= 0 && bestTs < ts; n--) {
            Block b = blocks.get(n);
            if (b.starts[0] >= bound || b.minTs > ts || b.maxTs <= bestTs) continue;
            checked++;
            if (!b.mayContain(hash)) { skipped++; continue; }
            for (int i = 0; i < b.count && b.starts[i] < bound; i++) {
                if (b.hashes[i] != hash || !b.matches(i, target, 0, target.length)) continue;
                long version = b.ts(i);
                if (version <= ts && version > bestTs) {
                    bestTs = version;
                    best = b;
                    index = i;
                }
            }
        }
        ProcessMetrics.pointBlocks.add(checked);
        ProcessMetrics.pointBloomNegatives.add(skipped);
        return best == null ? null : best.row(index);
    }

    /** Verify the exact extrema, including after a rolled-back insert widened a block's hints. */
    boolean matchesSeal(Layout.Segment seal) {
        if (size == 0) return false;
        byte[] lower = seal.lower() == null ? null : HEX.parseHex(seal.lower());
        byte[] upper = seal.upper() == null ? null : HEX.parseHex(seal.upper());
        boolean sawLower = lower == null, sawUpper = upper == null;
        long min = Long.MAX_VALUE, max = -1;
        for (var block : blocks) {
            for (int i = 0; i < block.count; i++) {
                long ts = block.ts(i);
                min = Math.min(min, ts);
                max = Math.max(max, ts);
                if (lower == null && upper == null) continue;
                ByteBuffer record = block.records[i];
                int off = block.offsets[i];
                int from = off + 4, to = from + record.getInt(off);
                if (lower != null) {
                    int cmp = Arrays.compareUnsigned(record.array(), from, to, lower, 0, lower.length);
                    if (cmp < 0) return false;
                    sawLower |= cmp == 0;
                }
                if (upper != null) {
                    int cmp = Arrays.compareUnsigned(record.array(), from, to, upper, 0, upper.length);
                    if (cmp > 0) return false;
                    sawUpper |= cmp == 0;
                }
            }
        }
        return sawLower && sawUpper && min == seal.minTs() && max == seal.maxTs();
    }

    void visit(BiConsumer<Long, SortedRun.Row> sink) {
        for (var b : blocks) for (int i = 0; i < b.count; i++) sink.accept(b.starts[i], b.row(i));
    }
}
