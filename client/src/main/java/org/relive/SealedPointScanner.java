package org.relive;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.UUID;
import java.util.zip.CRC32C;

/**
 * Streaming point-lookup scanner for an uncached sealed segment when the sealed backlog exceeds
 * {@link ReadCache#sealedBudget()}. Validates header, record framing, CRC32C, full seal statistics
 * ({@code rows}, {@code minTs}, {@code maxTs}, {@code lower}, {@code upper}), and intra-segment
 * duplicate-timestamp conflict detection for queried keys with zero heap retention in {@link ReadCache}
 * and zero per-row object allocations on non-matching rows.
 */
final class SealedPointScanner {
    private static final int DEFAULT_CHUNK_BYTES = 2 << 20;
    private static final HexFormat HEX = HexFormat.of();

    private SealedPointScanner() {}

    static SortedRun.Row[] scan(Path path, UUID storage, Layout.Segment sealed, int visibilityTimeoutMillis,
                                CfsIo io, boolean adaptive, String[] keys, long ts, long deadline) throws IOException {
        var local = adaptive && storage != null ? LocalSegments.find(storage, sealed.id(), path) : null;
        return scan(path, local, sealed, visibilityTimeoutMillis, io, adaptive, keys, ts, deadline,
                DEFAULT_CHUNK_BYTES, l -> new SegmentFile(path, l, io, visibilityTimeoutMillis));
    }

    static SortedRun.Row[] scan(Path path, LocalSegments.Handle local, Layout.Segment sealed, int visibilityTimeoutMillis,
                                CfsIo io, boolean adaptive, String[] keys, long ts, long deadline, int chunkBytes,
                                java.util.function.Function<LocalSegments.Handle, SegmentFile> files) throws IOException {
        long finalLength = sealed.length();
        if (finalLength < SegmentFormat.HEADER_BYTES)
            throw new IOException("Invalid final length of segment " + path);
        int targetCount = keys.length;
        byte[][] targets = new byte[targetCount][];
        for (int k = 0; k < targetCount; k++) targets[k] = HEX.parseHex(keys[k]);

        byte[] expectedLower = sealed.lower() == null ? null : HEX.parseHex(sealed.lower());
        byte[] expectedUpper = sealed.upper() == null ? null : HEX.parseHex(sealed.upper());
        boolean sawLower = expectedLower == null, sawUpper = expectedUpper == null;
        boolean sealMismatch = false;
        long rowCopies = 0, minTs = Long.MAX_VALUE, maxTs = Long.MIN_VALUE;

        boolean[] bestPresent = new boolean[targetCount];
        long[] bestTs = new long[targetCount];
        byte[][] bestVal = new byte[targetCount][];
        // Per-target intra-segment conflict tracker: fast 1-slot avoiding HashMap unless >= 2 timestamps match.
        boolean[] firstSeen = new boolean[targetCount];
        long[] firstTs = new long[targetCount];
        byte[][] firstVal = new byte[targetCount][];
        @SuppressWarnings("unchecked")
        HashMap<Long, byte[]>[] seenByTs = new HashMap[targetCount];

        try (var file = files.apply(local)) {
            ProcessMetrics.sealedLoads.increment();
            ProcessMetrics.sealedStreamScans.increment();
            if (local != null) ProcessMetrics.sealedLocalLoads.increment();

            long offset = 0;
            long suspect = -1;
            long visDeadline = System.nanoTime() + visibilityTimeoutMillis * 1_000_000L;
            boolean uncached = local == null || !adaptive;
            byte[] carry = new byte[0];

            while (offset < finalLength) {
                PointIO.check(deadline);
                long readFrom = offset + carry.length;
                int want = (int) Math.min(chunkBytes, finalLength - readFrom);
                if (carry.length >= 4 && offset >= SegmentFormat.HEADER_BYTES) {
                    int peekLen = ByteBuffer.wrap(carry, 0, 4).getInt();
                    if (peekLen >= 1 && peekLen <= SegmentFormat.MAX_PAYLOAD_BYTES) {
                        int need = SegmentFormat.OVERHEAD + peekLen - carry.length;
                        if (need > want) want = (int) Math.min(need, finalLength - readFrom);
                    }
                }
                byte[] fresh = want <= 0 ? new byte[0]
                        : !adaptive ? file.uncachedAlignedRange(readFrom, readFrom + want)
                        : uncached ? file.uncached(readFrom, readFrom + want)
                        : file.buffered(readFrom, readFrom + want);
                if (fresh.length > 0) {
                    ProcessMetrics.sealedLoadBytes.add(fresh.length);
                    ProcessMetrics.sealedStreamBytes.add(fresh.length);
                }
                byte[] buf;
                if (carry.length == 0) {
                    buf = fresh;
                } else if (fresh.length == 0) {
                    buf = carry;
                } else {
                    buf = new byte[carry.length + fresh.length];
                    System.arraycopy(carry, 0, buf, 0, carry.length);
                    System.arraycopy(fresh, 0, buf, carry.length, fresh.length);
                }

                int pos = 0;
                boolean bad = false;
                long decodeStarted = System.nanoTime();
                ProcessMetrics.reading(buf.length);
                try {
                    if (offset == 0) {
                        if (buf.length >= SegmentFormat.HEADER_BYTES) {
                            if (!SegmentFormat.isHeader(buf)) throw new IOException("Invalid segment header: " + path);
                            pos = SegmentFormat.HEADER_BYTES;
                            offset = SegmentFormat.HEADER_BYTES;
                        }
                    }
                    if (offset >= SegmentFormat.HEADER_BYTES) {
                        ByteBuffer view = ByteBuffer.wrap(buf);
                        while (pos + 4 <= buf.length) {
                            int payloadLen = view.getInt(pos);
                            if (payloadLen < 1 || payloadLen > SegmentFormat.MAX_PAYLOAD_BYTES) {
                                bad = true;
                                break;
                            }
                            long recBytes = (long) SegmentFormat.OVERHEAD + payloadLen;
                            if (offset + recBytes > finalLength) {
                                bad = true;
                                break;
                            }
                            if (pos + recBytes > buf.length) break; // incomplete record: carry to next chunk
                            int crcPos = pos + 4 + payloadLen;
                            if (crc32c(buf, pos, 4 + payloadLen) != view.getInt(crcPos)) {
                                bad = true;
                                break;
                            }
                            // Pass 1: validate framing & row bounds before committing any match state.
                            int bodyStart = pos + 4;
                            int bodyEnd = crcPos;
                            if (payloadLen < 4) {
                                bad = true;
                                break;
                            }
                            int rowCount = view.getInt(bodyStart);
                            if (rowCount < 1 || rowCount > SegmentFormat.MAX_ROWS) {
                                bad = true;
                                break;
                            }
                            int cur = bodyStart + 4;
                            boolean valid = true;
                            for (int r = 0; r < rowCount; r++) {
                                if (cur + 4 > bodyEnd) { valid = false; break; }
                                int keyLen = view.getInt(cur);
                                cur += 4;
                                if (keyLen < 1 || keyLen > RowCodec.MAX_FIELD_BYTES || cur + keyLen + 12 > bodyEnd) {
                                    valid = false;
                                    break;
                                }
                                long rowTs = view.getLong(cur + keyLen);
                                if (rowTs < 0) { valid = false; break; }
                                int valLen = view.getInt(cur + keyLen + 8);
                                if (valLen < -1 || valLen > RowCodec.MAX_FIELD_BYTES) { valid = false; break; }
                                int valBytes = Math.max(0, valLen);
                                cur += keyLen + 12 + valBytes;
                                if (cur > bodyEnd) { valid = false; break; }
                            }
                            if (!valid || cur != bodyEnd) {
                                bad = true;
                                break;
                            }
                            // Pass 2: record is verified; update seal stats and match queried keys in place.
                            cur = bodyStart + 4;
                            for (int r = 0; r < rowCount; r++) {
                                int keyLen = view.getInt(cur);
                                int keyOff = cur + 4;
                                long rowTs = view.getLong(keyOff + keyLen);
                                int valLen = view.getInt(keyOff + keyLen + 8);
                                int valOff = keyOff + keyLen + 12;
                                cur = valOff + Math.max(0, valLen);

                                rowCopies++;
                                if (rowTs < minTs) minTs = rowTs;
                                if (rowTs > maxTs) maxTs = rowTs;
                                if (expectedLower != null) {
                                    int cmp = Arrays.compareUnsigned(buf, keyOff, keyOff + keyLen,
                                            expectedLower, 0, expectedLower.length);
                                    if (cmp < 0) sealMismatch = true;
                                    else if (cmp == 0) sawLower = true;
                                }
                                if (expectedUpper != null) {
                                    int cmp = Arrays.compareUnsigned(buf, keyOff, keyOff + keyLen,
                                            expectedUpper, 0, expectedUpper.length);
                                    if (cmp > 0) sealMismatch = true;
                                    else if (cmp == 0) sawUpper = true;
                                }

                                for (int k = 0; k < targetCount; k++) {
                                    byte[] target = targets[k];
                                    if (keyLen != target.length
                                            || !Arrays.equals(buf, keyOff, keyOff + keyLen, target, 0, keyLen))
                                        continue;
                                    byte[] valCopy = valLen < 0 ? null : Arrays.copyOfRange(buf, valOff, valOff + valLen);
                                    recordMatch(path, k, rowTs, valCopy, ts,
                                            firstSeen, firstTs, firstVal, seenByTs, bestPresent, bestTs, bestVal);
                                }
                            }
                            pos = (int) (pos + recBytes);
                            offset += recBytes;
                            ProcessMetrics.decodedRecords.increment();
                            ProcessMetrics.decodedRows.add(rowCount);
                            ProcessMetrics.decodedBytes.add(recBytes);
                        }
                        // Fail fast if remaining bytes before finalLength cannot possibly hold a valid record.
                        if (!bad && offset < finalLength && offset + SegmentFormat.OVERHEAD + 4L > finalLength) {
                            bad = true;
                        }
                    }
                } finally {
                    ProcessMetrics.done(buf.length);
                    ProcessMetrics.decode.record(System.nanoTime() - decodeStarted);
                }

                if (bad) {
                    if (suspect == offset) throw new IOException("Corrupt segment record at offset " + offset + " of " + path);
                    suspect = offset;
                    uncached = true;
                    carry = new byte[0];
                } else if (fresh.length == 0 && pos == 0) {
                    if (System.nanoTime() > visDeadline)
                        throw new IOException("Sealed segment ends before its final length: " + path);
                    if (!uncached) {
                        uncached = true;
                        carry = new byte[0];
                    } else {
                        pause();
                    }
                } else {
                    carry = pos < buf.length ? Arrays.copyOfRange(buf, pos, buf.length) : new byte[0];
                }
            }
        }

        if (rowCopies == 0 || rowCopies != sealed.rows() || sealMismatch || !sawLower || !sawUpper
                || minTs != sealed.minTs() || maxTs != sealed.maxTs())
            throw new IOException("Segment differs from its seal: " + path);

        var out = new SortedRun.Row[targetCount];
        for (int k = 0; k < targetCount; k++) {
            if (!bestPresent[k]) continue;
            ProcessMetrics.materializedRows.increment();
            out[k] = new SortedRun.Row(keys[k], bestTs[k], bestVal[k] == null ? null : HEX.formatHex(bestVal[k]));
        }
        return out;
    }

    private static void recordMatch(Path path, int k, long rowTs, byte[] valCopy, long queryTs,
                                    boolean[] firstSeen, long[] firstTs, byte[][] firstVal,
                                    HashMap<Long, byte[]>[] seenByTs,
                                    boolean[] bestPresent, long[] bestTs, byte[][] bestVal) throws SegmentView.Conflict {
        if (!firstSeen[k]) {
            firstSeen[k] = true;
            firstTs[k] = rowTs;
            firstVal[k] = valCopy;
        } else if (seenByTs[k] == null && firstTs[k] == rowTs) {
            if (!Arrays.equals(firstVal[k], valCopy))
                throw new SegmentView.Conflict("Segment " + path + " holds different values of one version");
        } else {
            var map = seenByTs[k];
            if (map == null) {
                map = new HashMap<>(4);
                map.put(firstTs[k], firstVal[k]);
                seenByTs[k] = map;
            }
            if (map.containsKey(rowTs)) {
                if (!Arrays.equals(map.get(rowTs), valCopy))
                    throw new SegmentView.Conflict("Segment " + path + " holds different values of one version");
            } else {
                map.put(rowTs, valCopy);
            }
        }
        if (rowTs <= queryTs && (!bestPresent[k] || rowTs > bestTs[k])) {
            bestPresent[k] = true;
            bestTs[k] = rowTs;
            bestVal[k] = valCopy;
        }
    }

    private static int crc32c(byte[] data, int offset, int length) {
        var crc = new CRC32C();
        crc.update(data, offset, length);
        return (int) crc.getValue();
    }

    private static void pause() throws IOException {
        try { Thread.sleep(20); }
        catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted while reading a segment", interrupted);
        }
    }
}
