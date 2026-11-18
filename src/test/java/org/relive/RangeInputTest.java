package org.relive;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static org.junit.Assert.*;

public class RangeInputTest {
    @Rule public TemporaryFolder temporary = new TemporaryFolder();

    private byte[] contents() throws IOException {
        return contents("bb", "aa");
    }

    private byte[] contents(String latest, String older) throws IOException {
        var path = temporary.newFolder().toPath().resolve(UUID.randomUUID() + ".sst");
        var rows = new ArrayList<SortedRun.Row>();
        for (int i = 0; i < 1024; i++) {
            String key = String.format("%04x", i);
            rows.add(new SortedRun.Row(key, 9, latest.repeat(128)));
            rows.add(new SortedRun.Row(key, 3, older.repeat(128)));
        }
        var iterator = rows.iterator();
        SortedRun.write(path, () -> iterator.hasNext() ? iterator.next() : null, rows.size(), 1);
        return Files.readAllBytes(path);
    }

    private record Range(int length, long offset) {}
    private static class MemoryInput implements SortedRun.Input {
        final byte[] bytes;
        final List<Range> ranges = new ArrayList<>();
        int closes;
        MemoryInput(byte[] bytes) { this.bytes = bytes; }
        public long size() throws IOException { return bytes.length; }
        public synchronized ByteBuffer read(int length, long offset) throws IOException {
            assertTrue(offset >= 0 && length >= 0 && offset <= bytes.length - length);
            ranges.add(new Range(length, offset));
            return ByteBuffer.wrap(bytes, Math.toIntExact(offset), length).slice().asReadOnlyBuffer();
        }
        public void close() throws IOException { closes++; }
    }

    private static SortedRun.Row point(SortedRun run, String key, long ts) throws IOException {
        var rows = run.visible(new Protocol.Scan(key, true, key, true, false, 1), ts);
        var answer = rows.next();
        assertNull(rows.next());
        return answer;
    }

    @Test public void sharedBlocksAvoidRepeatedIoButCompleteCompactionReadsBypassAdmission() throws Exception {
        byte[] data = contents();
        for (long budget : new long[]{0, 1 << 20}) {
            var input = new MemoryInput(data);
            var cache = new SortedRun.BlockCache(budget);
            try (var run = new SortedRun(input, cache)) {
                point(run, "0200", 7);
                int first = input.ranges.size();
                for (int i = 0; i < 20; i++) assertEquals(
                        new SortedRun.Row("0200", i % 2 == 0 ? 3 : 9, (i % 2 == 0 ? "aa" : "bb").repeat(128)),
                        point(run, "0200", i % 2 == 0 ? 7 : 11));
                if (budget == 0) assertTrue(input.ranges.size() > first);
                else assertEquals(first, input.ranges.size());
                var before = cache.stats();
                int reads = input.ranges.size(), count = 0;
                var all = run.all();
                while (all.next() != null) count++;
                assertEquals(2048, count);
                assertTrue(input.ranges.size() > reads);
                assertEquals(before, cache.stats());
            }
        }
    }

    @Test public void evictionAndReopeningCannotAliasDifferentFilesOrBecomeTheOnlyDataSource() throws Exception {
        var cache = new SortedRun.BlockCache(20 * 1024);
        var first = new MemoryInput(contents());
        var second = new MemoryInput(contents("cc", "dd"));
        try (var left = new SortedRun(first, cache); var right = new SortedRun(second, cache)) {
            assertEquals("bb".repeat(128), point(left, "0010", 9).value());
            assertEquals("cc".repeat(128), point(right, "0010", 9).value());
            int reads = first.ranges.size();
            assertEquals("aa".repeat(128), point(left, "0010", 7).value());
            assertTrue(first.ranges.size() > reads);
            assertTrue(cache.stats().get("evictions") > 0);
            assertTrue(cache.stats().get("chargeBytes") <= 20 * 1024);
            reads = first.ranges.size();
            cache.clear();
            assertEquals(Long.valueOf(0), cache.stats().get("chargeBytes"));
            assertEquals("aa".repeat(128), point(left, "0010", 7).value());
            assertTrue(first.ranges.size() > reads);
        }
        var reopened = new MemoryInput(contents());
        try (var run = new SortedRun(reopened, cache)) {
            assertEquals("aa".repeat(128), point(run, "0010", 7).value());
            assertTrue(reopened.ranges.size() > 3);
        }
        for (long invalid : new long[]{-1, (64L << 20) + 1})
            assertThrows(IllegalArgumentException.class, () -> new SortedRun.BlockCache(invalid));
    }

    @Test public void corruptBlocksNeverEnterTheSharedCache() throws Exception {
        byte[] data = contents();
        data[20] ^= 1;
        var input = new MemoryInput(data);
        var cache = new SortedRun.BlockCache(1 << 20);
        try (var run = new SortedRun(input, cache)) {
            assertThrows(IOException.class, () -> point(run, "0000", 9));
            assertEquals(Long.valueOf(0), cache.stats().get("entries"));
            data[20] ^= 1;
            assertEquals("bb".repeat(128), point(run, "0000", 9).value());
            assertTrue(cache.stats().get("entries") > 0);
        }
    }

    @Test public void concurrentQueriesRemainCorrectAcrossSharedCacheEvictions() throws Exception {
        var cache = new SortedRun.BlockCache(32 * 1024);
        var workers = java.util.concurrent.Executors.newFixedThreadPool(4);
        try (var run = new SortedRun(new MemoryInput(contents()), cache)) {
            var checks = new ArrayList<java.util.concurrent.Future<?>>();
            for (int client = 0; client < 4; client++) {
                int id = client;
                checks.add(workers.submit(() -> {
                    for (int i = 0; i < 50; i++) {
                        String key = String.format("%04x", (97 * i + 13 * id) % 1024);
                        assertEquals(new SortedRun.Row(key, i % 2 == 0 ? 3 : 9,
                                (i % 2 == 0 ? "aa" : "bb").repeat(128)), point(run, key, i % 2 == 0 ? 7 : 11));
                    }
                    return null;
                }));
            }
            for (var check : checks) check.get(10, java.util.concurrent.TimeUnit.SECONDS);
            assertTrue(cache.stats().get("chargeBytes") <= 32 * 1024);
            assertTrue(cache.stats().get("evictions") > 0);
        } finally { workers.shutdownNow(); }
    }

    @Test public void invalidCacheBudgetsFailBeforeCreatingStoreState() throws Exception {
        String property = "relive.block.cache.bytes", previous = System.getProperty(property);
        var path = temporary.getRoot().toPath().resolve("budget");
        try {
            for (String invalid : List.of("-1", "67108865", "invalid")) {
                System.setProperty(property, invalid);
                assertThrows(IllegalArgumentException.class, () -> TestStores.open(path));
                assertFalse(Files.exists(path));
            }
            System.setProperty(property, "0");
            try (var store = TestStores.open(path)) {
                assertEquals(Long.valueOf(0), store.stats().blockCache().get("limitBytes"));
            }
        } finally {
            if (previous == null) System.clearProperty(property);
            else System.setProperty(property, previous);
        }
    }

    @Test public void pointLookupReadsMetadataAndSelectedBlocksWithoutDownloadingTheFile() throws Exception {
        var input = new MemoryInput(contents());
        var run = new SortedRun(input);
        try {
            assertEquals(2048, run.count());
            assertEquals(3, input.ranges.size());
            assertEquals(new Range(8, 0), input.ranges.get(0));
            assertEquals(new Range(24, input.bytes.length - 24L), input.ranges.get(1));
            var scan = new Protocol.Scan("0200", true, "0200", true, false, 1);
            var cursor = run.visible(scan, 7);
            assertEquals(new SortedRun.Row("0200", 3, "aa".repeat(128)), cursor.next());
            assertNull(cursor.next());
            assertEquals(input.ranges.stream().mapToLong(Range::length).sum(), run.bytesRead.get());
            assertTrue(run.bytesRead.get() < input.bytes.length / 4);
            assertTrue(run.retain());
            run.close();
            assertEquals(0, input.closes);
        } finally { run.close(); }
        assertEquals(1, input.closes);
        assertFalse(run.retain());
    }

    @Test public void historyScansDoNotRepeatedlyFetchAdjacentBlocks() throws Exception {
        byte[] bytes = contents();
        for (boolean reverse : new boolean[]{false, true}) for (long ts : new long[]{7, 11}) {
            var input = new MemoryInput(bytes);
            try (var run = new SortedRun(input)) {
                input.ranges.clear();
                var scan = new Protocol.Scan(null, true, null, false, reverse, 0);
                var rows = run.visible(scan, ts);
                for (int i = 0; i < 1024; i++) {
                    int key = reverse ? 1023 - i : i;
                    assertEquals(new SortedRun.Row(String.format("%04x", key), ts == 7 ? 3 : 9,
                            (ts == 7 ? "aa" : "bb").repeat(128)), rows.next());
                }
                assertNull(rows.next());
                long distinct = input.ranges.stream().map(Range::offset).distinct().count();
                assertTrue("Data reads=" + input.ranges.size() + ", distinct blocks=" + distinct,
                        input.ranges.size() <= distinct + 2);
            }
        }
    }

    @Test public void completeHistoryReadCoalescesRangesAndStillChecksLaterBlocks() throws Exception {
        byte[] bytes = contents();
        var input = new MemoryInput(bytes);
        try (var run = new SortedRun(input)) {
            input.ranges.clear();
            var rows = run.all();
            for (int i = 0; i < 1024; i++) {
                assertEquals(new SortedRun.Row(String.format("%04x", i), 9, "bb".repeat(128)), rows.next());
                assertEquals(new SortedRun.Row(String.format("%04x", i), 3, "aa".repeat(128)), rows.next());
            }
            assertNull(rows.next());
            long directory = ByteBuffer.wrap(bytes, bytes.length - 24, 8).getLong();
            assertEquals(directory - 8, input.ranges.stream().mapToLong(Range::length).sum());
            assertEquals("Whole history fits in one bounded sequential window", 1, input.ranges.size());
        }
        bytes[bytes.length / 2] ^= 1;
        try (var run = new SortedRun(new MemoryInput(bytes))) {
            var rows = run.all();
            assertEquals(new SortedRun.Row("0000", 9, "bb".repeat(128)), rows.next());
            IOException error = assertThrows(IOException.class, () -> { while (rows.next() != null) {} });
            assertEquals("Sorted block checksum failed", error.getMessage());
        }
    }

    @Test public void sequentialReadRetainsLargeValuesEmptyValuesAndTombstones() throws Exception {
        var path = temporary.newFolder().toPath().resolve(UUID.randomUUID() + ".sst");
        var expected = new ArrayList<SortedRun.Row>();
        for (int i = 0; i < 80; i++) {
            String key = String.format("%04x", i);
            expected.add(new SortedRun.Row(key, 30, ""));
            expected.add(new SortedRun.Row(key, 20, null));
            expected.add(new SortedRun.Row(key, 10, "ab".repeat(65536)));
        }
        var iterator = expected.iterator();
        SortedRun.write(path, () -> iterator.hasNext() ? iterator.next() : null, expected.size(), 1);
        var input = new MemoryInput(Files.readAllBytes(path));
        try (var run = new SortedRun(input)) {
            input.ranges.clear();
            var rows = run.all();
            for (var row : expected) assertEquals(row, rows.next());
            assertNull(rows.next());
            assertTrue(input.ranges.size() > 1);
            assertTrue(input.ranges.stream().allMatch(r -> r.length() <= 8 << 20));
        }
    }

    @Test public void rejectsShortOrOversizedRangeResponsesAndClosesFailedInputs() throws Exception {
        byte[] bytes = contents();
        for (int difference : new int[]{-1, 1}) {
            var input = new MemoryInput(bytes) {
                @Override public ByteBuffer read(int length, long offset) throws IOException {
                    super.read(length, offset);
                    return ByteBuffer.allocate(length + difference);
                }
            };
            assertThrows(EOFException.class, () -> new SortedRun(input));
            assertEquals(1, input.closes);
        }
        var input = new MemoryInput(bytes) {
            @Override public ByteBuffer read(int length, long offset) throws IOException {
                ByteBuffer result = super.read(length, offset);
                return offset == 8 ? result.limit(length - 1) : result;
            }
        };
        try (var run = new SortedRun(input)) {
            assertThrows(EOFException.class, () -> run.all().next());
        }
    }

    @Test public void rangeReadsRetainFooterDirectoryAndBlockCorruptionChecks() throws Exception {
        byte[] bytes = contents();
        for (int at : new int[]{bytes.length - 1, bytes.length - 25}) {
            byte[] corrupt = bytes.clone();
            corrupt[at] ^= 1;
            var input = new MemoryInput(corrupt);
            assertThrows(IOException.class, () -> new SortedRun(input));
            assertEquals(1, input.closes);
        }
        bytes[20] ^= 1;
        try (var run = new SortedRun(new MemoryInput(bytes))) {
            IOException error = assertThrows(IOException.class, () -> run.all().next());
            assertEquals("Sorted block checksum failed", error.getMessage());
        }
    }

    @Test public void directBuffersWorkAndCleanupPreservesTheOriginalFailure() throws Exception {
        var direct = new MemoryInput(contents()) {
            @Override public ByteBuffer read(int length, long offset) throws IOException {
                return ByteBuffer.allocateDirect(length).put(super.read(length, offset)).flip();
            }
        };
        try (var run = new SortedRun(direct)) {
            assertEquals(new SortedRun.Row("0000", 9, "bb".repeat(128)), run.all().next());
        }
        var broken = new MemoryInput(new byte[0]) {
            @Override public long size() throws IOException { throw new IOException("size failure"); }
            @Override public void close() throws IOException { throw new IOException("close failure"); }
        };
        IOException error = assertThrows(IOException.class, () -> new SortedRun(broken));
        assertEquals("size failure", error.getMessage());
        assertEquals("close failure", error.getSuppressed()[0].getMessage());
    }
}
