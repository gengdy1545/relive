package org.relive;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.HexFormat;

/** Binary form of one version: int32 key length, key, int64 timestamp, int32 value length (-1 marks a tombstone), value. */
final class RowCodec {
    static final int MAX_FIELD_BYTES = 65_536;
    private static final HexFormat HEX = HexFormat.of();
    private static final int OVERHEAD = 16;

    private RowCodec() {}

    static int size(SortedRun.Row row) {
        return OVERHEAD + row.key().length() / 2 + (row.value() == null ? 0 : row.value().length() / 2);
    }

    static void encode(SortedRun.Row row, ByteBuffer out) {
        byte[] key = HEX.parseHex(row.key());
        out.putInt(key.length).put(key).putLong(row.ts());
        if (row.value() == null) {
            out.putInt(-1);
        } else {
            byte[] value = HEX.parseHex(row.value());
            out.putInt(value.length).put(value);
        }
    }

    static byte[] encode(SortedRun.Row row) {
        var out = ByteBuffer.allocate(size(row));
        encode(row, out);
        return out.array();
    }

    /** Validate a row in place without constructing strings or a Row. */
    static void skip(ByteBuffer in) throws IOException {
        if (in.remaining() < OVERHEAD) throw new IOException("Truncated row");
        int key = in.getInt();
        if (key < 1 || key > MAX_FIELD_BYTES || key > in.remaining() - 12)
            throw new IOException("Invalid key length");
        in.position(in.position() + key);
        if (in.getLong() < 0) throw new IOException("Invalid row timestamp");
        int value = in.getInt();
        if (value < -1 || value > MAX_FIELD_BYTES || value > in.remaining())
            throw new IOException("Invalid value length");
        if (value > 0) in.position(in.position() + value);
    }

    static SortedRun.Row decode(ByteBuffer in) throws IOException {
        String key = hex(in, 1);
        if (in.remaining() < 12) throw new IOException("Invalid row encoding");
        long ts = in.getLong();
        if (ts < 0) throw new IOException("Invalid row timestamp");
        int length = in.getInt();
        if (length == -1) return new SortedRun.Row(key, ts, null);
        return new SortedRun.Row(key, ts, bytes(in, length, 0));
    }

    private static String hex(ByteBuffer in, int minimum) throws IOException {
        if (in.remaining() < 4) throw new IOException("Invalid row encoding");
        return bytes(in, in.getInt(), minimum);
    }

    private static String bytes(ByteBuffer in, int length, int minimum) throws IOException {
        if (length < minimum || length > MAX_FIELD_BYTES || length > in.remaining())
            throw new IOException("Invalid row field length");
        var bytes = new byte[length];
        in.get(bytes);
        return HEX.formatHex(bytes);
    }
}
