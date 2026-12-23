package org.relive;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.UUID;

import static org.junit.Assert.*;

public class OpeningPointTest {
    @Rule public TemporaryFolder temp = new TemporaryFolder();

    private static final class Source implements SortedRun.Input {
        private final byte[] data;
        int calls;
        Source(byte[] data) { this.data = data; }
        public long size() { return data.length; }
        public void close() {}
        public ByteBuffer read(int n, long pos) {
            calls++;
            return ByteBuffer.wrap(Arrays.copyOfRange(data, (int) pos, (int) pos + n));
        }
    }

    private byte[] history(int estimate) throws IOException {
        var file = temp.newFolder().toPath().resolve("data");
        // At 32 framed bytes per row, version 1 is the first row of block two.
        int[] n = {513};
        SortedRun.writeFile(file, () -> n[0] == 0 ? null :
                new SortedRun.Row("ab".repeat(12), n[0]--, n[0] == 0 ? null : ""), estimate);
        return Files.readAllBytes(file);
    }

    private static SortedRun.Row point(SortedRun run, long ts, SortedRun.Opening opening) throws IOException {
        String key = "ab".repeat(12);
        return run.visible(new Protocol.Scan(key, true, key, true, false, 1), ts, opening).next();
    }

    private static SortedRun open(Source source, SortedRun.Opening opening, ReadCache cache, UUID id) throws IOException {
        return new SortedRun(source, cache, id, 0, opening);
    }

    @Test public void exactFenceSkipsOnlyTheUnnecessaryPredecessor() throws IOException {
        byte[] bytes = history(20000);
        var source = new Source(bytes);
        var opening = new SortedRun.Opening();
        try (var run = open(source, opening, new ReadCache(1000000), UUID.randomUUID())) {
            assertEquals(2, source.calls);
            assertNull(point(run, 1, opening).value());
            assertEquals(3, source.calls);
            assertEquals("", point(run, 2, opening).value());
            assertEquals(4, source.calls);
            for (int i = 1; i <= 513; i++) assertEquals(i, point(run, i, opening).ts());
        }
        var original = new Source(bytes);
        try (var run = new SortedRun(original)) {
            assertNull(point(run, 1, null).value());
            assertEquals(4, original.calls);
        }
    }

    @Test public void corruptDemandedTailFailsAndAnotherReaderCanRetry() throws IOException {
        byte[] bytes = history(513);
        var cache = new ReadCache(1000000);
        var id = UUID.randomUUID();
        var bad = new Source(bytes.clone());
        bad.data[40] ^= 1;
        var opening = new SortedRun.Opening();
        try (var run = open(bad, opening, cache, id)) {
            assertNull(point(run, 1, opening).value()); // unrelated corrupt predecessor not demanded
            assertThrows(IOException.class, () -> point(run, 2, opening));
            assertEquals(1, bad.calls);
        }
        var good = new Source(bytes);
        try (var run = open(good, null, cache, id)) {
            assertEquals(2, point(run, 2, opening).ts()); // a foreign opening cannot supply this block
            assertEquals(2, good.calls);
        }
    }

    @Test public void onlyCompleteBlocksCanUseTheOpeningBytes() throws IOException {
        var path = temp.newFolder().toPath().resolve("test");
        int[] i = {0};
        SortedRun.writeFile(path, () -> i[0] == 20 ? null : new SortedRun.Row(
                Integer.toHexString(32 + i[0]++), 2, "bb".repeat(8192)), 20);
        var source = new Source(Files.readAllBytes(path));
        var opening = new SortedRun.Opening();
        try (var run = open(source, opening, new ReadCache(1000000), UUID.randomUUID())) {
            for (String key : new String[]{"33", "32", "2d", "20"}) {
                var row = run.visible(new Protocol.Scan(key, true, key, true, false, 1), 3, opening).next();
                assertEquals(key, row.key());
                assertEquals(key.equals("20") ? 3 : key.equals("2d") ? 2 : 1, source.calls);
            }
        }
    }
}
