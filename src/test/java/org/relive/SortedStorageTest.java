package org.relive;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.relive.Protocol.*;
import java.io.IOException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeMap;
import java.util.Random;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import static org.junit.Assert.*;
import static org.relive.IndexStoreTest.*;
import static org.relive.TestStores.collect;
import static org.relive.TestStores.writeAndWait;

public class SortedStorageTest {
    @Rule public TemporaryFolder temporary = new TemporaryFolder();

    static void awaitFlushed(IndexStore store) throws Exception {
        for (int i = 0; i < 500 && store.stats().frozenMemtables() > 0; i++) Thread.sleep(10);
        assertEquals(0, store.stats().frozenMemtables());
    }

    @Test public void timestampBoundsAvoidImpossibleExactReadsButKeepTombstoneConflicts() throws Exception {
        var path = temporary.newFolder().toPath();
        try (var store = TestStores.open(path)) {
            writeAndWait(store, write(put("01", 0, "aa"))); store.flush();
            writeAndWait(store, write(put("02", 0, "bb"))); store.flush(); store.compact();
            collect(store, read(0, all())); // Open and validate immutable metadata before counting data reads.
            long gets = store.stats().objectStorage().callsByOperation().get("GetObject");
            writeAndWait(store, write(put("01", 30, "cc"), delete("01", 20), put("01", 10, "ab")));
            assertEquals(gets, store.stats().objectStorage().callsByOperation().get("GetObject").longValue());
            store.flush(); store.compact();
            long wal = store.stats().walBytes();
            writeAndWait(store, write(delete("01", 20)));
            assertEquals(wal, store.stats().walBytes());
            assertThrows(IndexStore.Conflict.class, () -> writeAndWait(store, write(put("01", 20, "ee"))));
        }
        try (var reopened = TestStores.open(path)) {
            assertEquals(List.of(new Entry("01", 0, "aa")), collect(reopened, read(5, point("01"))).scans().get(0));
            assertEquals(List.of(new Entry("01", 10, "ab")), collect(reopened, read(15, point("01"))).scans().get(0));
            assertTrue(collect(reopened, read(25, point("01"))).scans().get(0).isEmpty());
            assertEquals(List.of(new Entry("01", 30, "cc")), collect(reopened, read(35, point("01"))).scans().get(0));
        }
    }

    @Test public void timestampBoundsIncludeInteriorExtremaAndRejectEmptyFiles() throws Exception {
        var rows = List.of(new SortedRun.Row("01", 10, "aa"), new SortedRun.Row("02", Long.MAX_VALUE, null),
                new SortedRun.Row("03", 0, "bb"), new SortedRun.Row("04", 20, "cc"));
        for (var contents : List.of(rows, List.<SortedRun.Row>of())) {
            var file = temporary.newFolder().toPath().resolve(java.util.UUID.randomUUID() + ".sst");
            var iterator = contents.iterator();
            if (contents.isEmpty()) {
                assertThrows(IllegalArgumentException.class,
                        () -> SortedRun.write(file, () -> null, 0, 0));
                continue;
            }
            SortedRun.write(file, () -> iterator.hasNext() ? iterator.next() : null, contents.size(), 0);
            try (var run = new SortedRun(file)) {
                assertTrue(run.mayContainVersion(0));
                assertTrue(run.mayContainVersion(Long.MAX_VALUE));
                assertEquals(rows.get(1), run.visible(point("02"), Long.MAX_VALUE).next());
            }
        }
    }

    @Test(timeout = 60000) public void journalCursorCrossesBufferAndReplayFlushBoundaries() throws Exception {
        var path = temporary.newFolder().toPath();
        try (var writer = TestStores.open(path, 8L << 20); var reader = TestStores.open(path, 64 << 10)) {
            for (long ts : new long[]{20, 10}) for (int first = 0; first < 512; first += 16) {
                var rows = new ArrayList<Mutation>();
                for (int i = first; i < first + 16; i++)
                    rows.add(put(String.format("%06x", i), ts, (ts == 10 ? "aa" : "bb").repeat(64)));
                writeAndWait(writer, new Write(rows));
            }
            for (int i = 0; i < 8; i++) {
                writeAndWait(writer, write(delete(String.format("%06x", i), 30)));
                writeAndWait(writer, write(put(String.format("%06x", i), 40, "cc")));
            }
            // One frame also exceeds the cursor's entire buffer.
            writeAndWait(writer, write(put("ffff", 50, "ab".repeat(40000))));
            assertTrue(Files.size(path.resolve("journal")) > 64 * 1024);
            for (boolean compacted : new boolean[]{false, true}) {
                if (compacted) { reader.flush(); reader.compact(); }
                for (long ts : new long[]{15, 25, 35, 45}) {
                    var expected = new ArrayList<Entry>();
                    for (int i = 0; i < 512; i++) {
                        if (i < 8 && ts == 35) continue;
                        long selected = i < 8 && ts == 45 ? 40 : ts == 15 ? 10 : 20;
                        String value = selected == 40 ? "cc" : (selected == 10 ? "aa" : "bb").repeat(64);
                        expected.add(new Entry(String.format("%06x", i), selected, value));
                    }
                    assertEquals(expected, collect(reader, read(ts, all())).scans().get(0));
                }
                assertEquals(List.of(new Entry("ffff", 50, "ab".repeat(40000))),
                        collect(reader, read(50, point("ffff"))).scans().get(0));
            }
        }
    }

    @Test public void spillCompactAndReopenPreserveVersionsTombstonesAndIdenticalRetries() throws Exception {
        var path = temporary.newFolder().toPath();
        var first = write(put("1001", 10, "aa"), put("2001", 10, "aa"));
        try (var writer = TestStores.open(path, 1024); var reader = TestStores.open(path, 1024)) {
            writeAndWait(writer, first); writer.flush();
            writeAndWait(writer, write(put("1001", 40, "cc"), put("2002", 40, "cc"))); writer.flush();
            writeAndWait(writer, write(delete("1001", 30), delete("2001", 30))); writer.flush();
            assertEquals(3, writer.stats().runCount());
            long fileBytes = 0;
            for (var descriptor : TestStores.layout(path).runs()) fileBytes += Files.size(path.resolve(descriptor.name()));
            assertEquals(fileBytes, writer.stats().flushBytes());
            assertEquals(Files.size(path.resolve("journal")) - 8, writer.stats().walBytes());
            var before = collect(reader, read(40, all()));
            var stats = writer.compact();
            assertEquals(1, stats.runCount());
            assertTrue(stats.compactionReadBytes() > 0);
            assertEquals(TestStores.objectBytes(path, TestStores.layout(path).runs().get(0).name()), stats.compactionWriteBytes());
            assertEquals(before, collect(reader, read(40, all())));
            assertTrue(collect(reader, read(35, all())).scans().get(0).isEmpty());
            assertEquals(List.of(new Entry("1001", 10, "aa"), new Entry("2001", 10, "aa")),
                    collect(reader, read(25, all())).scans().get(0));
            long wal = stats.walBytes();
            writeAndWait(reader, first);
            assertEquals(wal, reader.stats().walBytes());
            assertThrows(IndexStore.Conflict.class, () -> writeAndWait(reader, write(put("1001", 10, "ff"))));
            // Retired CFS files remain readable by readers on other NFS clients until the stopped run is reclaimed.
            try (var files = Files.list(path)) { assertEquals(3, files.filter(f -> f.toString().endsWith(".sst")).count()); }
            assertFalse(Files.exists(path.resolve("level1")));
            assertTrue(TestStores.layout(path).runs().stream().allMatch(run -> run.level() == 1));
        }
        try (var reopened = TestStores.open(path, 1024)) {
            assertEquals(0, reopened.stats().memoryCharge());
            assertEquals(List.of(new Entry("1001", 40, "cc")), collect(reopened, read(40, point("1001"))).scans().get(0));
            assertEquals(List.of(new Entry("1001", 10, "aa")), collect(reopened, read(25, point("1001"))).scans().get(0));
            writeAndWait(reopened, first);
        }
    }

    @Test public void largeBatchSpillsWithoutCommitMetadata() throws Exception {
        var path = temporary.newFolder().toPath();
        var rows = new ArrayList<Mutation>();
        for (int i = 0; i < 8; i++) rows.add(put(String.format("%02x", i), 0, "aa"));
        var batch = new Write(rows);
        try (var store = TestStores.open(path, 1024)) {
            writeAndWait(store, batch); awaitFlushed(store);
            assertEquals(0, store.stats().memoryCharge());
            var run = TestStores.layout(path).runs().get(0);
            try (var sorted = new SortedRun(path.resolve(run.name()))) { assertEquals(8, sorted.count()); }
        }
        try (var reopened = TestStores.open(path, 1024)) {
            long wal = reopened.stats().walBytes(); writeAndWait(reopened, batch);
            assertEquals(wal, reopened.stats().walBytes());
            assertEquals(8, collect(reopened, read(0, all())).scans().get(0).size());
        }
    }

    @Test public void failedObjectUploadLeavesThePublishedLayoutAndRowsIntact() throws Exception {
        var path = temporary.newFolder().toPath();
        Layout before;
        try (var store = TestStores.open(path)) {
            writeAndWait(store, write(put("01", 10, "aa"))); store.flush();
            writeAndWait(store, write(put("02", 20, "bb"))); store.flush();
            before = TestStores.layout(path);
            TestStores.failNextUpload();
            assertThrows(IOException.class, store::compact);
            assertEquals(before, TestStores.layout(path));
        }
        try (var reopened = TestStores.open(path)) {
            assertEquals(List.of(new Entry("01", 10, "aa"), new Entry("02", 20, "bb")),
                    collect(reopened, read(20, all())).scans().get(0));
            reopened.compact();
            assertTrue(TestStores.layout(path).runs().stream().allMatch(run -> run.level() == 1));
        }
    }

    @Test public void sortedReadsMatchIndependentModelAcrossOutOfOrderWritesAndMaintenance() throws Exception {
        var path = temporary.newFolder().toPath();
        var model = new TreeMap<String, TreeMap<Long, String>>();
        try (var store = TestStores.open(path, 64L << 20)) {
            for (long ts : new long[]{40, 0, 20, 30}) {
                var changes = new ArrayList<Mutation>();
                for (int i = 0; i < 2000; i++) {
                    if (ts != 0 && i % (ts == 40 ? 7 : 5) != 0) continue;
                    String key = String.format("%04x", i * 3), value = ts == 30 ? null : String.format("%02x", ts).repeat(200);
                    changes.add(put(key, ts, value));
                    model.computeIfAbsent(key, k -> new TreeMap<>()).put(ts, value);
                }
                writeAndWait(store, new Write(changes));
                if (ts != 30) store.flush();
            }
            checkRanges(store, model, new Random(11));
            store.flush(); checkRanges(store, model, new Random(12));
            store.compact(); checkRanges(store, model, new Random(13));
        }
        try (var store = TestStores.open(path)) { checkRanges(store, model, new Random(14)); }
    }

    private static void checkRanges(IndexStore store, TreeMap<String, TreeMap<Long, String>> model, Random random) throws Exception {
        for (int n = 0; n < 300; n++) {
            long ts = new long[]{0, 10, 20, 25, 30, 35, 40, Long.MAX_VALUE}[random.nextInt(8)];
            String lower = random.nextInt(8) == 0 ? null : String.format("%04x", random.nextInt(6100));
            String upper = random.nextInt(8) == 0 ? null : n % 3 == 0 ? lower : String.format("%04x", random.nextInt(6100));
            if (lower != null && upper != null && lower.compareTo(upper) > 0) { String t = lower; lower = upper; upper = t; }
            boolean li = n % 3 == 0 || random.nextBoolean(), ui = n % 3 == 0 || random.nextBoolean(), reverse = random.nextBoolean();
            int limit = random.nextInt(4) == 0 ? 0 : 1 + random.nextInt(40);
            var expected = new ArrayList<Entry>();
            var keys = new ArrayList<>(model.keySet());
            if (reverse) java.util.Collections.reverse(keys);
            for (String key : keys) {
                if (lower != null && (key.compareTo(lower) < 0 || !li && key.equals(lower))) continue;
                if (upper != null && (key.compareTo(upper) > 0 || !ui && key.equals(upper))) continue;
                var visible = model.get(key).floorEntry(ts);
                if (visible == null || visible.getValue() == null) continue;
                if (limit > 0 && expected.size() == limit) break;
                expected.add(new Entry(key, visible.getKey(), visible.getValue()));
            }
            var scan = new Scan(lower, li, upper, ui, reverse, limit);
            assertEquals(scan.toString() + " ts=" + ts, expected, collect(store, read(ts, scan)).scans().get(0));
        }
    }

    @Test public void seekSkipsLongHistoriesAcrossBlocksInBothDirections() throws Exception {
        var path = temporary.newFolder().toPath().resolve(java.util.UUID.randomUUID() + ".sst");
        var rows = new ArrayList<SortedRun.Row>();
        for (String key : List.of("01", "0100", "02")) for (int ts = 9999; ts >= 0; ts--)
            rows.add(new SortedRun.Row(key, ts, ts == 3000 ? null : String.format("%04x", ts)));
        var iterator = rows.iterator();
        SortedRun.write(path, () -> iterator.hasNext() ? iterator.next() : null, rows.size(), 0);
        try (var run = new SortedRun(path)) {
            for (boolean reverse : List.of(false, true)) {
                run.bytesRead.set(0);
                var cursor = run.visible(new Scan("01", true, "02", true, reverse, 0), 3000);
                var actual = new ArrayList<SortedRun.Row>();
                for (var row = cursor.next(); row != null; row = cursor.next()) actual.add(row);
                var keys = reverse ? List.of("02", "0100", "01") : List.of("01", "0100", "02");
                assertEquals(keys, actual.stream().map(SortedRun.Row::key).toList());
                assertTrue(actual.stream().allMatch(row -> row.ts() == 3000 && row.value() == null));
                assertTrue("read all history: " + run.bytesRead.get(), run.bytesRead.get() < Files.size(path) / 3);
            }
            assertEquals(0, run.visible(point("01"), 0).next().ts());
            assertEquals(9999, run.visible(point("01"), Long.MAX_VALUE).next().ts());
        }
    }

    @Test(timeout = 60000) public void concurrentFlushAndCompactionKeepOneCopyOfEveryVersion() throws Exception {
        var path = temporary.newFolder().toPath();
        var pool = Executors.newFixedThreadPool(2);
        var stop = new java.util.concurrent.atomic.AtomicBoolean();
        try (var writer = TestStores.open(path, 8192); var other = TestStores.open(path, 8192)) {
            writer.levelOneBytes = 16384; other.levelOneBytes = 16384;
            var reading = pool.submit(() -> { while (!stop.get()) collect(other, read(Long.MAX_VALUE, all())); return null; });
            var compacting = pool.submit(() -> { while (!stop.get()) { other.compact(); Thread.sleep(5); } return null; });
            try {
                for (int i = 0; i < 400; i++) writeAndWait(writer, write(put(String.format("%04x", i % 100), i, String.format("%04x", i))));
            } finally { stop.set(true); }
            reading.get(30, TimeUnit.SECONDS); compacting.get(30, TimeUnit.SECONDS);
            writer.flush(); other.flush(); writer.compact();
            for (var store : List.of(writer, other)) {
                var rows = collect(store, read(399, all())).scans().get(0);
                assertEquals(100, rows.size()); assertEquals(new Entry("0001", 301, "012d"), rows.get(1));
            }
            assertTrue(TestStores.layout(path).runs().stream().filter(run -> run.level() == 1).count() > 1);
        } finally { stop.set(true); pool.shutdownNow(); }
    }

    @Test(timeout = 60000) public void backgroundFlushOpensItsFileBeforeWritersNeedIt() throws Exception {
        var path = temporary.newFolder().toPath();
        try (var store = TestStores.open(path, 8192)) {
            for (int i = 0; i < 40; i++) writeAndWait(store, write(put(String.format("%04x", i), 0, "aa".repeat(100))));
            awaitFlushed(store);
            var field = IndexStore.class.getDeclaredField("open");
            field.setAccessible(true);
            var opened = ((java.util.Map<?, ?>) field.get(store)).keySet();
            var levelZero = TestStores.layout(path).runs().stream().filter(run -> run.level() == 0).map(Layout.Run::name).toList();
            assertFalse(levelZero.isEmpty());
            assertTrue(opened + " lacks " + levelZero, opened.containsAll(levelZero));
        }
    }

    @Test(timeout = 60000) public void compactionOpensItsOutputsBeforeWritersNeedThem() throws Exception {
        var path = temporary.newFolder().toPath();
        try (var store = TestStores.open(path, 1 << 20)) {
            store.levelOneBytes = 16384;
            for (int round = 0; round < 2; round++) {
                var rows = new ArrayList<Mutation>();
                for (int i = 0; i < 128; i++) rows.add(put(String.format("%04x", i + 128 * round), 0, "aa".repeat(64)));
                writeAndWait(store, new Write(rows)); store.flush();
            }
            store.compact();
            var field = IndexStore.class.getDeclaredField("open");
            field.setAccessible(true);
            var opened = ((java.util.Map<?, ?>) field.get(store)).keySet();
            var levelOne = TestStores.layout(path).runs().stream().filter(run -> run.level() == 1).map(Layout.Run::name).toList();
            assertTrue(levelOne.size() >= 2);
            // Otherwise the next write's conflict check opens each object (HEAD, directory, Bloom) under the lock.
            assertTrue(opened + " lacks " + levelOne, opened.containsAll(levelOne));
            writeAndWait(store, write(put("0000", 0, "aa".repeat(64))));
            assertThrows(IndexStore.Conflict.class, () -> writeAndWait(store, write(put("0001", 0, "bb"))));
        }
    }

    @Test(timeout = 60000) public void rangeSplitCompactionKeepsHistoryAcrossLevelOneBoundaries() throws Exception {
        var path = temporary.newFolder().toPath();
        var model = new TreeMap<String, TreeMap<Long, String>>();
        try (var store = TestStores.open(path, 1 << 20)) {
            store.levelOneBytes = 16384;
            var first = new ArrayList<Mutation>();
            for (int i = 0; i < 256; i++) first.add(put(String.format("%04x", i), 0, "aa".repeat(64)));
            writeAndWait(store, new Write(first.subList(0, 128))); store.flush();
            writeAndWait(store, new Write(first.subList(128, 256))); store.flush(); store.compact();
            var boundaries = TestStores.layout(path).runs().stream().filter(run -> run.level() == 1)
                    .map(run -> run.bounds().lower()).sorted().toList();
            assertTrue("level-1 files: " + boundaries.size(), boundaries.size() >= 3);
            for (var mutation : first) model.computeIfAbsent(mutation.key(), k -> new TreeMap<>()).put(0L, mutation.value());
            // Every key gets new history; boundary keys and their predecessors also get a delete and reinsert.
            var second = new ArrayList<Mutation>();
            for (int i = 0; i < 256; i++) {
                String key = String.format("%04x", i);
                boolean edge = boundaries.contains(key) || boundaries.contains(String.format("%04x", i + 1));
                second.add(put(key, 10, String.format("b%03x", i)));
                if (edge || i % 7 == 0) second.add(delete(key, 20));
                if (edge) second.add(put(key, 30, String.format("c%03x", i)));
            }
            writeAndWait(store, new Write(second)); store.flush(); store.compact();
            for (var mutation : second) model.get(mutation.key()).put(mutation.ts(), mutation.value());
            var runs = TestStores.layout(path).runs();
            assertTrue(runs.stream().allMatch(run -> run.level() == 1));
            for (var a : runs) for (var b : runs) if (a != b) assertTrue(a.disjoint(b));
            for (long ts : new long[]{0, 10, 20, 30}) {
                var expected = new ArrayList<Entry>();
                model.forEach((key, history) -> {
                    var visible = history.floorEntry(ts);
                    if (visible != null && visible.getValue() != null) expected.add(new Entry(key, visible.getKey(), visible.getValue()));
                });
                assertEquals("read_ts " + ts, expected, collect(store, read(ts, all())).scans().get(0));
            }
        }
    }

    @Test(timeout = 60000) public void backgroundCompactionCreatesDisjointLevelOneFiles() throws Exception {
        var path = temporary.newFolder().toPath();
        try (var store = TestStores.open(path, 8192)) {
            store.levelOneBytes = 16384;
            for (int i = 0; i < 600; i++) writeAndWait(store, write(put(String.format("%04x", i % 100), i, "aa".repeat(100))));
            awaitFlushed(store);
            for (int i = 0; i < 500 && store.stats().compactionWriteBytes() == 0; i++) Thread.sleep(10);
            assertTrue(store.stats().compactionWriteBytes() > 0);
            var layout = TestStores.layout(path);
            assertTrue(layout.runs().stream().filter(run -> run.level() == 0).count() <= 8);
            assertTrue(layout.runs().stream().anyMatch(run -> run.level() == 1));
            for (long ts : new long[]{0, 99, 199, 599}) {
                var rows = collect(store, read(ts, all())).scans().get(0);
                assertEquals(Math.min(100, ts + 1), rows.size());
                for (var row : rows) assertEquals(ts - Math.floorMod(ts - Integer.parseInt(row.key(), 16), 100), row.ts());
            }
        }
    }

    @Test public void bloomFilterKeepsEveryKeyAndHasBoundedFalsePositives() throws Exception {
        var path = temporary.newFolder().toPath().resolve(java.util.UUID.randomUUID() + ".sst");
        var rows = new ArrayList<SortedRun.Row>();
        for (int i = 0; i < 20000; i++) rows.add(new SortedRun.Row(String.format("%08x", 2 * i), 0, "aa"));
        var iterator = rows.iterator();
        SortedRun.write(path, () -> iterator.hasNext() ? iterator.next() : null, rows.size(), 0);
        try (var run = new SortedRun(path)) {
            int falsePositives = 0;
            for (int i = 0; i < 20000; i++) assertTrue(run.mayContain(String.format("%08x", 2 * i)));
            // 32 bits/key, 11 probes: ~1.3 expected; arithmetic in-block probes gave ~100 (5e-4).
            for (int i = 0; i < 200000; i++) if (run.mayContain(String.format("%08x", 2 * i + 1))) falsePositives++;
            assertTrue("false positives: " + falsePositives, falsePositives < 15);
        }
    }

    @Test public void logicalBytesDescribeOnlyStoredKeyTimestampValueRows() throws Exception {
        var path = temporary.newFolder().toPath();
        long expected = "{\"key\":\"01\",\"ts\":0,\"value\":\"aa\"}".length()
                + "{\"key\":\"02\",\"ts\":10,\"value\":null}".length();
        try (var store = TestStores.open(path)) {
            writeAndWait(store, write(put("01", 0, "aa"), delete("02", 10)));
            assertEquals(expected, store.stats().logicalMutationBytes());
        }
        try (var store = TestStores.open(path)) { assertEquals(expected, store.stats().logicalMutationBytes()); }
    }

    @Test public void layoutReadRetainsSizeAndUtf8Validation() throws Exception {
        var path = temporary.newFolder().toPath();
        try (var metadata = new Metadata(path)) {
            assertEquals(Layout.empty(), metadata.layout());
            metadata.saveLayout(Layout.empty());
            assertEquals(Layout.empty(), metadata.layout());
            try (var file = new java.io.RandomAccessFile(path.resolve("layout").toFile(), "rw")) {
                file.setLength(Protocol.MAX_BYTES + 1L);
            }
            assertThrows(IOException.class, () -> metadata.layout());
            Files.write(path.resolve("layout"), new byte[]{(byte) 0xc3, (byte) 0x28});
            assertThrows(java.nio.charset.CharacterCodingException.class, () -> metadata.layout());
        }
    }

    @Test public void corruptedManifestAndSortedRowsAreRejected() throws Exception {
        var path = temporary.newFolder().toPath();
        try (var store = TestStores.open(path, 1024)) {
            writeAndWait(store, write(put("01", 1, "aa")));
            store.flush();
        }
        var layout = TestStores.layout(path);
        var file = path.resolve(layout.runs().get(0).name());
        byte[] bytes = Files.readAllBytes(file);
        bytes[20] ^= 1;
        Files.write(file, bytes);
        try (var store = TestStores.open(path, 1024)) {
            assertThrows(IOException.class, () -> collect(store, read(Long.MAX_VALUE, all())));
        }
        Files.writeString(path.resolve("layout"), "{\"body\":\"{}\",\"sha256\":\"wrong\"}");
        assertThrows(IOException.class, () -> TestStores.open(path, 1024));
    }

    @Test public void bloomFilterSkipsFilesWithoutThePointKeyAndOtherwiseFailsClosed() throws Exception {
        var path = temporary.newFolder().toPath();
        try (var store = TestStores.open(path, 1024 * 1024)) {
            writeAndWait(store, write(put("01", 1, "aa"), put("03", 1, "cc")));
            store.flush();
            writeAndWait(store, write(put("00", 2, "00"), put("ff", 2, "ff")));
            store.flush();
        }
        var spanning = path.resolve(TestStores.layout(path).runs().get(1).name());
        byte[] bytes = Files.readAllBytes(spanning);
        bytes[20] ^= 1; // inside the first data block; the block directory and filter stay intact
        Files.write(spanning, bytes);
        try (var store = TestStores.open(path, 1024 * 1024)) {
            // The spanning file's bounds include 01, so only its filter keeps this read away from the damaged block.
            assertEquals(List.of(new Entry("01", 1, "aa")),
                    collect(store, read(Long.MAX_VALUE, new Scan( "01", true, "01", true, false, 0))).scans().get(0));
            assertThrows(IOException.class, () -> collect(store, read(Long.MAX_VALUE, new Scan( "00", true, "00", true, false, 0))));
        }
        try (var store = TestStores.open(path, 1024 * 1024)) {
            assertThrows(IOException.class, () -> collect(store, read(Long.MAX_VALUE, new Scan( "01", true, "03", true, false, 0))));
        }
        bytes = Files.readAllBytes(spanning);
        bytes[bytes.length - 30] ^= 1; // the filter at the end of the directory
        Files.write(spanning, bytes);
        try (var store = TestStores.open(path, 1024 * 1024)) {
            assertThrows(IOException.class, () -> collect(store, read(Long.MAX_VALUE, new Scan( "01", true, "01", true, false, 0))));
        }
    }

    @Test public void journalProgressMakesReaderValidateThePublishedLayout() throws Exception {
        var path = temporary.newFolder().toPath();
        try (var writer = TestStores.open(path, 1024 * 1024); var reader = TestStores.open(path, 1024 * 1024)) {
            writeAndWait(writer, write(put("01", 1, "aa")));
            writer.flush();
            assertEquals(List.of(new Entry("01", 1, "aa")), collect(reader, read(Long.MAX_VALUE, all())).scans().get(0));
            var layout = path.resolve("layout");
            writeAndWait(writer, write(put("02", 2, "bb")));
            writer.compact();
            assertEquals(1, reader.stats().runCount()); // the compaction marker makes the reader reload
            writeAndWait(writer, write(put("03", 3, "cc")));
            Files.writeString(layout, "{\"body\":\"{}\",\"sha256\":\"wrong\"}");
            assertThrows(IOException.class, () -> collect(reader, read(Long.MAX_VALUE, all())));
        }
    }

    @Test public void pressureFlushBuildsOnALayoutSavedWithoutItsMarker() throws Exception {
        var path = temporary.newFolder().toPath();
        try (var store = TestStores.open(path, 1024)) {
            writeAndWait(store, write(put("01", 1, "aa")));
            var current = TestStores.layout(path);
            // A publisher that saved this layout and stopped before appending its marker.
            var unmarked = new Layout(current.generation() + 1, current.position(),
                    current.logicalBytes(), current.flushBytes(), current.compactionReadBytes(), current.compactionWriteBytes(),
                    current.runs());
            try (var metadata = new Metadata(path)) { metadata.saveLayout(unmarked); }
            var large = new ArrayList<Protocol.Mutation>();
            for (int i = 0; i < 8; i++) large.add(put(String.format("%02x", 16 + i), 2, "bb"));
            // The background flush reloads the saved layout and builds on it instead of on this handle's copy.
            writeAndWait(store, new Protocol.Write(large));
            awaitFlushed(store);
            var replaced = TestStores.layout(path);
            assertEquals(unmarked.generation() + 1, replaced.generation());
            assertTrue(replaced.runs().containsAll(unmarked.runs()));
            assertEquals(1, replaced.runs().size());
        }
        try (var reopened = TestStores.open(path, 1024)) {
            assertEquals(List.of(new Entry("01", 1, "aa")), collect(reopened, read(1, all())).scans().get(0));
            assertEquals(9, collect(reopened, read(2, all())).scans().get(0).size());
        }
    }

    @Test public void ownLayoutMarkerKeepsLaterReadsOffTheLayoutFile() throws Exception {
        var path = temporary.newFolder().toPath();
        try (var store = TestStores.open(path, 1024 * 1024); var other = TestStores.open(path, 1024 * 1024)) {
            writeAndWait(store, write(put("01", 1, "aa")));
            store.flush();
            writeAndWait(store, write(put("02", 2, "bb")));
            store.flush();
            assertEquals(1, store.compact().runCount()); // publishes a layout and its marker
            var layout = path.resolve("layout");
            byte[] saved = Files.readAllBytes(layout);
            Files.writeString(layout, "{\"body\":\"{}\",\"sha256\":\"wrong\"}");
            // This handle appended both layout markers itself, so it has nothing to reload.
            assertEquals(2, collect(store, read(Long.MAX_VALUE, all())).scans().get(0).size());
            Files.write(layout, saved);
            writeAndWait(other, write(put("03", 3, "cc")));
            Files.writeString(layout, "{\"body\":\"{}\",\"sha256\":\"wrong\"}");
            assertThrows(IOException.class, () -> collect(store, read(Long.MAX_VALUE, all())));
        }
    }
}
