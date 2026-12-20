package org.relive;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Random;
import java.util.TreeMap;
import org.junit.Test;
import static org.junit.Assert.*;

public class SegmentPointIndexTest {
    private static void append(SegmentPointIndex index, long offset, SortedRun.Row... rows) throws Exception {
        byte[] data = SegmentFormat.encode(Arrays.asList(rows));
        index.append(data, 0, data.length, offset);
    }

    @Test public void snapshotsAgreeWithIndependentMapAcrossBlocksAndResizes() throws Exception {
        var data = new SegmentPointIndex();
        var histories = new HashMap<String, TreeMap<Long, SortedRun.Row>>();
        var random = new Random(781291L);
        var hex = HexFormat.of();
        for (int group = 0; group < 60; group++) {
            var batch = new ArrayList<SortedRun.Row>();
            for (int i = 0; i < 97; i++) {
                String key = hex.toHexDigits(random.nextInt(320));
                long ts = random.nextInt(1000);
                var values = histories.computeIfAbsent(key, k -> new TreeMap<>());
                var row = values.computeIfAbsent(ts, t -> new SortedRun.Row(key, t,
                        t % 7 == 0 ? null : t % 3 == 0 ? "" : hex.toHexDigits(t.longValue())));
                batch.add(row);
            }
            append(data, group, batch.toArray(SortedRun.Row[]::new));
        }
        for (var e : histories.entrySet()) for (long ts : new long[]{0, 37, 101, 550, 999, Long.MAX_VALUE}) {
            var expected = e.getValue().floorEntry(ts);
            assertEquals(expected == null ? null : expected.getValue(), data.newest(e.getKey(), ts, 60));
        }
        assertNull(data.newest("fff1", Long.MAX_VALUE, 60));
        var flat = new ArrayList<SortedRun.Row>();
        data.visit((off, row) -> flat.add(row));
        assertEquals(histories.values().stream().mapToInt(TreeMap::size).sum(), flat.size());
    }

    @Test public void boundsConflictRollbackAndTombstones() throws Exception {
        var data = new SegmentPointIndex();
        var initial = new SortedRun.Row("ab", 0, "");
        var deletion = new SortedRun.Row("ab", Long.MAX_VALUE, null);
        append(data, 8, initial);
        append(data, 100, deletion, initial);
        assertEquals(initial, data.newest("ab", Long.MAX_VALUE, 100));
        assertEquals(deletion, data.newest("ab", Long.MAX_VALUE, 101));
        assertNull(data.newest("ab", 0, 8));
        assertThrows(SegmentView.Conflict.class, () -> append(data, 200,
                new SortedRun.Row("ab00", 10, "ff"), new SortedRun.Row("ab", 0, null)));
        assertNull(data.newest("ab00", 10, 300));
        assertEquals(initial, data.newest("ab", 0, 300));
    }

    @Test public void multiBlockRecordHonorsItsSingleBoundaryAndDoesNotMaterializeMisses() throws Exception {
        var data = new SegmentPointIndex();
        var rows = new SortedRun.Row[2 * SegmentPointIndex.ROWS + 2];
        for (int i = 0; i < rows.length; i++)
            rows[i] = new SortedRun.Row(HexFormat.of().toHexDigits(i), i, "aabb");
        long start = ProcessMetrics.materializedRows.sum();
        append(data, 8, rows);
        for (var row : rows) assertNull(data.newest(row.key(), row.ts(), 8));
        assertNull(data.newest("ab", Long.MAX_VALUE, 9));
        assertEquals(start, ProcessMetrics.materializedRows.sum());
        for (int i : new int[]{0, 1023, 1024, rows.length - 1})
            assertEquals(rows[i], data.newest(rows[i].key(), Long.MAX_VALUE, 9));
        assertEquals(start + 4, ProcessMetrics.materializedRows.sum());
    }

    @Test public void validationMatchesFullDecodeEvenWhenChecksumsAreRecomputed() {
        byte[] good = SegmentFormat.encode(List.of(new SortedRun.Row("ab", 0, ""), new SortedRun.Row("fe", 7, null)));
        for (int i = 0; i < good.length - 4; i++) {
            for (int replacement : new int[]{0,1,127,255}) {
                byte[] data = good.clone();
                data[i] = (byte) replacement;
                ByteBuffer.wrap(data).putInt(data.length - 4, SegmentFormat.crc(data, 0, data.length - 4));
                assertEquals(SegmentFormat.parse(data, 0).status(), SegmentFormat.parse(data, 0, false).status());
            }
        }
    }
}
