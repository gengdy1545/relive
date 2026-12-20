package org.relive;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.zip.CRC32C;

/** Segment layout: a magic header, then records of whole write requests; see docs/format.md. */
final class SegmentFormat {
    static final byte[] MAGIC = "RELVSEG\n".getBytes(StandardCharsets.US_ASCII);
    static final int HEADER_BYTES = 8, MAX_PAYLOAD_BYTES = 8 << 20, OVERHEAD = 8, MAX_ROWS = 10_000;

    /** Largest complete segment the maintenance reader can materialize. */
    static final long MAX_SEGMENT_BYTES = Integer.MAX_VALUE / 2;

    /** A record either passes every check, may still be arriving, or fails a check. */
    enum Status { COMPLETE, INCOMPLETE, INVALID }

    /** For an invalid record {@code next} is the claimed end, or -1 when its length is unusable. */
    record Parsed(Status status, List<SortedRun.Row> rows, int next) {}

    /** The encoded rows of one write request, without a record's length, row count and checksum. */
    record Rows(byte[] bytes, int count) {}

    private SegmentFormat() {}

    static byte[] encode(Collection<SortedRun.Row> rows) { return encode(rows, MAX_PAYLOAD_BYTES); }

    /** One record of a write; {@code maxPayloadBytes} is the configured limit, at most the format's 8 MiB. */
    static byte[] encode(Collection<SortedRun.Row> rows, int maxPayloadBytes) { return record(List.of(rows(rows, maxPayloadBytes))); }

    /** A write's rows, which alone fit one record within {@code maxPayloadBytes}. */
    static Rows rows(Collection<SortedRun.Row> rows, int maxPayloadBytes) {
        if (rows.isEmpty() || rows.size() > MAX_ROWS) throw new IllegalArgumentException("A write requires 1..10000 rows");
        long size = 4;
        for (var row : rows) size += RowCodec.size(row);
        if (size > Math.min(maxPayloadBytes, MAX_PAYLOAD_BYTES))
            throw new IllegalArgumentException("Write exceeds the record limit of " + Math.min(maxPayloadBytes, MAX_PAYLOAD_BYTES) + " bytes");
        var encoded = ByteBuffer.allocate((int) size - 4);
        for (var row : rows) RowCodec.encode(row, encoded);
        return new Rows(encoded.array(), rows.size());
    }

    /**
     * One record holding the rows of one or more writes, each whole: a record is visible entirely or not at all, so
     * every write it holds stays all-or-nothing. A single write's record is the same bytes as {@link #encode}.
     */
    static byte[] record(List<Rows> writes) {
        long size = 4, count = 0;
        for (var write : writes) {
            size += write.bytes().length;
            count += write.count();
        }
        if (writes.isEmpty() || count > MAX_ROWS || size > MAX_PAYLOAD_BYTES)
            throw new IllegalArgumentException("A record holds 1..10000 rows within " + MAX_PAYLOAD_BYTES + " bytes");
        var record = ByteBuffer.allocate(OVERHEAD + (int) size);
        record.putInt((int) size).putInt((int) count);
        for (var write : writes) record.put(write.bytes());
        record.putInt(crc(record.array(), 0, record.position()));
        return record.array();
    }

    /** Reads the record at {@code from} of a segment's bytes. */
    static Parsed parse(byte[] data, int from) {
        return parse(data, from, true);
    }

    /** The compact point index requests validation only. A valid record then has no row list. */
    static Parsed parse(byte[] data, int from, boolean materialize) {
        int remaining = data.length - from;
        if (remaining < 4) return new Parsed(Status.INCOMPLETE, null, -1);
        var buffer = ByteBuffer.wrap(data);
        int length = buffer.getInt(from);
        if (length < 1 || length > MAX_PAYLOAD_BYTES) return new Parsed(Status.INVALID, null, -1);
        int next = from + OVERHEAD + length;
        if (remaining < OVERHEAD + length) return new Parsed(Status.INCOMPLETE, null, next);
        if (crc(data, from, 4 + length) != buffer.getInt(from + 4 + length)) return new Parsed(Status.INVALID, null, next);
        try {
            return new Parsed(Status.COMPLETE, payload(buffer, from + 4, length, materialize), next);
        } catch (IOException malformed) {
            return new Parsed(Status.INVALID, null, next);
        }
    }

    private static List<SortedRun.Row> payload(ByteBuffer buffer, int from, int length, boolean materialize) throws IOException {
        var in = buffer.slice(from, length);
        if (length < 4) throw new IOException("Truncated record");
        int count = in.getInt();
        if (count < 1 || count > MAX_ROWS || count > length / 4) throw new IOException("Invalid record row count");
        var rows = materialize ? new ArrayList<SortedRun.Row>(count) : null;
        for (int i = 0; i < count; i++) {
            if (materialize) rows.add(RowCodec.decode(in));
            else RowCodec.skip(in);
        }
        if (in.hasRemaining()) throw new IOException("Trailing record bytes");
        return rows;
    }

    static boolean isHeader(byte[] data) {
        return data.length >= HEADER_BYTES && Arrays.equals(data, 0, HEADER_BYTES, MAGIC, 0, HEADER_BYTES);
    }

    static int crc(byte[] bytes, int offset, int length) {
        var crc = new CRC32C();
        crc.update(bytes, offset, length);
        return (int) crc.getValue();
    }
}
