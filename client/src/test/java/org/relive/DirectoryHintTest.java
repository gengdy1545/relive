package org.relive;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;

import static org.junit.Assert.*;

public class DirectoryHintTest {
    @Rule public TemporaryFolder tmp = new TemporaryFolder();

    private static class Input implements SortedRun.Input {
        final byte[] data;
        final List<Integer> lengths = new ArrayList<>();
        Input(byte[] data) { this.data = data; }
        public long size() { return data.length; }
        public ByteBuffer read(int n, long start) {
            lengths.add(n);
            return ByteBuffer.wrap(Arrays.copyOfRange(data, (int) start, (int) start + n));
        }
        public void close() {}
    }

    @Test public void suffixIsAHintAndTheFooterAuthenticatesTheDirectory() throws Exception {
        var file = tmp.getRoot().toPath().resolve("sst");
        var w = SortedRun.writeFile(file, new SortedRun.Rows() {
            int i;
            public SortedRun.Row next() {
                return i == 20000 ? null : new SortedRun.Row(HexFormat.of().toHexDigits(i++), 1, null);
            }
        }, 20000);
        byte[] data = Files.readAllBytes(file);
        int tail = w.tailBytes();
        assertTrue(tail > 65536);
        for (int hint : new int[]{0, tail - 1, tail, tail + 1, Integer.MAX_VALUE}) {
            var input = new Input(data);
            try (var run = new SortedRun(input, null, null, 0, null, hint)) {
                int n = SortedRun.usableTail(hint, data.length) ? hint : 65536;
                assertEquals(n < tail ? List.of(n, tail - n) : List.of(n), input.lengths);
                assertEquals(20000, run.count());
                assertTrue(run.mayContain("00000002"));
                assertEquals(new SortedRun.Row("00000002", 1, null), run.rows("00000002", true, null, false, false).next());
            }
        }
        data[data.length - tail] ^= 1;
        for (int hint : new int[]{tail - 1, tail, tail + 1})
            assertThrows(IOException.class, () -> new SortedRun(new Input(data), null, null, 0, null, hint));
    }

    @Test public void optionalHintSurvivesReplayAndCanBeDroppedBeforePublication() {
        var id = UUID.randomUUID();
        var run = new Layout.Run(id, 1, 200000, 12, "01", "ff", 1, 10, 70000);
        var legacy = run.withoutTail();
        String encoded = Protocol.JSON.toJson(legacy);
        assertEquals("{\"id\":\"" + id + "\",\"level\":1,\"bytes\":200000,\"rows\":12,\"lower\":\"01\","
                + "\"upper\":\"ff\",\"minTs\":1,\"maxTs\":10}", encoded);
        assertEquals(legacy, Protocol.decode(encoded, Layout.Run.class));
        for (String bad : List.of("null", "true", "-1", "300000", "70000.0", "\"70000\""))
            assertThrows(IllegalArgumentException.class, () -> Protocol.decode(
                    Protocol.JSON.toJson(run).replace("70000", bad), Layout.Run.class));
        var e = new LayoutEvent.Lower(id, id, List.of(), List.of(), List.of(run), 1);
        var replay = Layout.EMPTY.apply(LayoutEvent.decode(e.encode()));
        assertEquals(List.of(run), Layout.fromLines(replay.lines()).level1());
        assertSame(e, Maintenance.fitEvent(e));
        var many = new ArrayList<Layout.Run>();
        for (int i = 0; i < 2600; i++) {
            String k = HexFormat.of().toHexDigits(i);
            many.add(new Layout.Run(UUID.randomUUID(), 1, 200000, 12, k, k, 1, 10, 70000));
        }
        var over = new LayoutEvent.Lower(id, id, List.of(), List.of(), many, 1);
        assertTrue(over.encode().length() > 390 * 1024);
        var fit = (LayoutEvent.Lower) Maintenance.fitEvent(over);
        assertTrue(fit.encode().length() <= 390 * 1024);
        assertEquals(many.stream().map(Layout.Run::withoutTail).toList(), fit.outputs());
    }

    @Test public void usableTailAcceptsUpTo16MiBForLargeSstsAndRejectsAbove() {
        long sst64MiB = 64L << 20;
        int fourMiB = 4 * 1024 * 1024;
        int fiveMiB = 5 * 1024 * 1024;
        int sixteenMiB = 16 * 1024 * 1024;
        assertTrue("4 MiB + 1 must be accepted for 64 MiB SSTs", SortedRun.usableTail(fourMiB + 1, sst64MiB));
        assertTrue("5 MiB tail (typical 64 MiB SST) must be accepted", SortedRun.usableTail(fiveMiB, sst64MiB));
        assertTrue("16 MiB boundary must be accepted", SortedRun.usableTail(sixteenMiB, sst64MiB));
        assertFalse("above 16 MiB must be rejected", SortedRun.usableTail(sixteenMiB + 1, sst64MiB));
        assertFalse("tail exceeding bytes - 8 must be rejected", SortedRun.usableTail(fiveMiB, fiveMiB + 7));

        var id = UUID.randomUUID();
        var run = new Layout.Run(id, 1, sst64MiB, 1_100_000L, "01", "ff", 1, 10, fiveMiB);
        var event = new LayoutEvent.Lower(id, id, List.of(), List.of(), List.of(run), 1);
        var replay = Layout.EMPTY.apply(LayoutEvent.decode(event.encode()));
        assertEquals(List.of(run), Layout.fromLines(replay.lines()).level1());
        assertEquals(fiveMiB, Layout.fromLines(replay.lines()).level1().get(0).tailBytes());
    }
}
