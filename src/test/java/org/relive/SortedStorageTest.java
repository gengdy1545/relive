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

public class SortedStorageTest {
    @Rule public TemporaryFolder temporary = new TemporaryFolder();

    static void awaitFlushed(IndexStore store) throws Exception {
        for (int i = 0; i < 500 && store.stats().frozenMemtables() > 0; i++) Thread.sleep(10);
        assertEquals(0, store.stats().frozenMemtables());
    }

    @Test public void spillCompactAndReopenPreserveVersionsTombstonesAndIdenticalRetries() throws Exception {
        var path = temporary.newFolder().toPath();
        var first = write(put("1001", 10, "aa"), put("2001", 10, "aa"));
        try (var writer = new IndexStore(path, 1024); var reader = new IndexStore(path, 1024)) {
            writer.write(first); writer.flush();
            writer.write(write(put("1001", 40, "cc"), put("2002", 40, "cc"))); writer.flush();
            writer.write(write(delete("1001", 30), delete("2001", 30))); writer.flush();
            assertEquals(3, writer.stats().runCount());
            long fileBytes = 0;
            for (var descriptor : Layout.load(path).runs()) fileBytes += Files.size(path.resolve(descriptor.name()));
            assertEquals(fileBytes, writer.stats().flushBytes());
            assertEquals(Files.size(path.resolve("journal")) - 8, writer.stats().walBytes());
            var before = reader.read(read(40, all()));
            var stats = writer.compact();
            assertEquals(1, stats.runCount());
            assertTrue(stats.compactionReadBytes() > 0);
            assertEquals(Files.size(path.resolve("level1").resolve(Layout.load(path).runs().get(0).name())), stats.compactionWriteBytes());
            assertEquals(before, reader.read(read(40, all())));
            assertTrue(reader.read(read(35, all())).scans().get(0).isEmpty());
            assertEquals(List.of(new Entry("1001", 10, "aa"), new Entry("2001", 10, "aa")),
                    reader.read(read(25, all())).scans().get(0));
            long wal = stats.walBytes();
            reader.write(first);
            assertEquals(wal, reader.stats().walBytes());
            assertThrows(IndexStore.Conflict.class, () -> reader.write(write(put("1001", 10, "ff"))));
            try (var files = Files.list(path)) { assertEquals(0, files.filter(f -> f.toString().endsWith(".sst")).count()); }
        }
        try (var reopened = new IndexStore(path, 1024)) {
            assertEquals(0, reopened.stats().memoryCharge());
            assertEquals(List.of(new Entry("1001", 40, "cc")), reopened.read(read(40, point("1001"))).scans().get(0));
            assertEquals(List.of(new Entry("1001", 10, "aa")), reopened.read(read(25, point("1001"))).scans().get(0));
            reopened.write(first);
        }
    }

    @Test public void largeBatchSpillsWithoutCommitMetadata() throws Exception {
        var path = temporary.newFolder().toPath();
        var rows = new ArrayList<Mutation>();
        for (int i = 0; i < 8; i++) rows.add(put(String.format("%02x", i), 0, "aa"));
        var batch = new Write(rows);
        try (var store = new IndexStore(path, 1024)) {
            store.write(batch); awaitFlushed(store);
            assertEquals(0, store.stats().memoryCharge());
            var run = Layout.load(path).runs().get(0);
            try (var sorted = new SortedRun(path.resolve(run.name()))) { assertEquals(8, sorted.count()); }
        }
        try (var reopened = new IndexStore(path, 1024)) {
            long wal = reopened.stats().walBytes(); reopened.write(batch);
            assertEquals(wal, reopened.stats().walBytes());
            assertEquals(8, reopened.read(read(0, all())).scans().get(0).size());
        }
    }

    @Test public void sortedReadsMatchIndependentModelAcrossOutOfOrderWritesAndMaintenance() throws Exception {
        var path = temporary.newFolder().toPath();
        var model = new TreeMap<String, TreeMap<Long, String>>();
        try (var store = new IndexStore(path, 64L << 20)) {
            for (long ts : new long[]{40, 0, 20, 30}) {
                var changes = new ArrayList<Mutation>();
                for (int i = 0; i < 2000; i++) {
                    if (ts != 0 && i % (ts == 40 ? 7 : 5) != 0) continue;
                    String key = String.format("%04x", i * 3), value = ts == 30 ? null : String.format("%02x", ts).repeat(200);
                    changes.add(put(key, ts, value));
                    model.computeIfAbsent(key, k -> new TreeMap<>()).put(ts, value);
                }
                store.write(new Write(changes));
                if (ts != 30) store.flush();
            }
            checkRanges(store, model, new Random(11));
            store.flush(); checkRanges(store, model, new Random(12));
            store.compact(); checkRanges(store, model, new Random(13));
        }
        try (var store = new IndexStore(path)) { checkRanges(store, model, new Random(14)); }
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
            assertEquals(scan.toString() + " ts=" + ts, expected, store.read(read(ts, scan)).scans().get(0));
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
        try (var writer = new IndexStore(path, 8192); var other = new IndexStore(path, 8192)) {
            writer.levelOneBytes = 16384; other.levelOneBytes = 16384;
            var reading = pool.submit(() -> { while (!stop.get()) other.read(read(Long.MAX_VALUE, all())); return null; });
            var compacting = pool.submit(() -> { while (!stop.get()) { other.compact(); Thread.sleep(5); } return null; });
            try {
                for (int i = 0; i < 400; i++) writer.write(write(put(String.format("%04x", i % 100), i, String.format("%04x", i))));
            } finally { stop.set(true); }
            reading.get(30, TimeUnit.SECONDS); compacting.get(30, TimeUnit.SECONDS);
            writer.flush(); other.flush(); writer.compact();
            for (var store : List.of(writer, other)) {
                var rows = store.read(read(399, all())).scans().get(0);
                assertEquals(100, rows.size()); assertEquals(new Entry("0001", 301, "012d"), rows.get(1));
            }
            assertTrue(Layout.load(path).runs().stream().filter(run -> run.level() == 1).count() > 1);
        } finally { stop.set(true); pool.shutdownNow(); }
    }

    @Test(timeout = 60000) public void backgroundCompactionCreatesDisjointLevelOneFiles() throws Exception {
        var path = temporary.newFolder().toPath();
        try (var store = new IndexStore(path, 8192)) {
            store.levelOneBytes = 16384;
            for (int i = 0; i < 600; i++) store.write(write(put(String.format("%04x", i % 100), i, "aa".repeat(100))));
            awaitFlushed(store);
            for (int i = 0; i < 500 && store.stats().compactionWriteBytes() == 0; i++) Thread.sleep(10);
            assertTrue(store.stats().compactionWriteBytes() > 0);
            var layout = Layout.load(path);
            assertTrue(layout.runs().stream().filter(run -> run.level() == 0).count() <= 8);
            assertTrue(layout.runs().stream().anyMatch(run -> run.level() == 1));
            for (long ts : new long[]{0, 99, 199, 599}) {
                var rows = store.read(read(ts, all())).scans().get(0);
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
            for (int i = 0; i < 20000; i++) {
                assertTrue(run.mayContain(String.format("%08x", 2 * i)));
                if (run.mayContain(String.format("%08x", 2 * i + 1))) falsePositives++;
            }
            assertTrue("false positives: " + falsePositives, falsePositives < 60);
        }
    }

    @Test public void logicalBytesDescribeOnlyStoredKeyTimestampValueRows() throws Exception {
        var path = temporary.newFolder().toPath();
        long expected = "{\"key\":\"01\",\"ts\":0,\"value\":\"aa\"}".length()
                + "{\"key\":\"02\",\"ts\":10,\"value\":null}".length();
        try (var store = new IndexStore(path)) {
            store.write(write(put("01", 0, "aa"), delete("02", 10)));
            assertEquals(expected, store.stats().logicalMutationBytes());
        }
        try (var store = new IndexStore(path)) { assertEquals(expected, store.stats().logicalMutationBytes()); }
    }

    @Test public void corruptedManifestAndSortedRowsAreRejected() throws Exception {
        var path = temporary.newFolder().toPath();
        try (var store = new IndexStore(path, 1024)) {
            store.write(write(put("01", 1, "aa")));
            store.flush();
        }
        var layout = Layout.load(path);
        var file = path.resolve(layout.runs().get(0).name());
        byte[] bytes = Files.readAllBytes(file);
        bytes[20] ^= 1;
        Files.write(file, bytes);
        try (var store = new IndexStore(path, 1024)) {
            assertThrows(IOException.class, () -> store.read(read(Long.MAX_VALUE, all())));
        }
        Files.writeString(path.resolve("layout"), "{\"body\":\"{}\",\"sha256\":\"wrong\"}");
        assertThrows(IOException.class, () -> new IndexStore(path, 1024));
    }

    @Test public void bloomFilterSkipsFilesWithoutThePointKeyAndOtherwiseFailsClosed() throws Exception {
        var path = temporary.newFolder().toPath();
        try (var store = new IndexStore(path, 1024 * 1024)) {
            store.write(write(put("01", 1, "aa"), put("03", 1, "cc")));
            store.flush();
            store.write(write(put("00", 2, "00"), put("ff", 2, "ff")));
            store.flush();
        }
        var spanning = path.resolve(Layout.load(path).runs().get(1).name());
        byte[] bytes = Files.readAllBytes(spanning);
        bytes[20] ^= 1; // inside the first data block; the block directory and filter stay intact
        Files.write(spanning, bytes);
        try (var store = new IndexStore(path, 1024 * 1024)) {
            // The spanning file's bounds include 01, so only its filter keeps this read away from the damaged block.
            assertEquals(List.of(new Entry("01", 1, "aa")),
                    store.read(read(Long.MAX_VALUE, new Scan( "01", true, "01", true, false, 0))).scans().get(0));
            assertThrows(IOException.class, () -> store.read(read(Long.MAX_VALUE, new Scan( "00", true, "00", true, false, 0))));
        }
        try (var store = new IndexStore(path, 1024 * 1024)) {
            assertThrows(IOException.class, () -> store.read(read(Long.MAX_VALUE, new Scan( "01", true, "03", true, false, 0))));
        }
        bytes = Files.readAllBytes(spanning);
        bytes[bytes.length - 30] ^= 1; // the filter at the end of the directory
        Files.write(spanning, bytes);
        try (var store = new IndexStore(path, 1024 * 1024)) {
            assertThrows(IOException.class, () -> store.read(read(Long.MAX_VALUE, new Scan( "01", true, "01", true, false, 0))));
        }
    }

    @Test public void unchangedJournalSkipsLayoutReloadAndAnyAppendReloadsIt() throws Exception {
        var path = temporary.newFolder().toPath();
        try (var writer = new IndexStore(path, 1024 * 1024); var reader = new IndexStore(path, 1024 * 1024)) {
            writer.write(write(put("01", 1, "aa")));
            writer.flush();
            assertEquals(List.of(new Entry("01", 1, "aa")), reader.read(read(Long.MAX_VALUE, all())).scans().get(0));
            var layout = path.resolve("layout");
            byte[] saved = Files.readAllBytes(layout);
            Files.writeString(layout, "{\"body\":\"{}\",\"sha256\":\"wrong\"}");
            // The journal did not move, so the reader must not touch the damaged layout.
            assertEquals(List.of(new Entry("01", 1, "aa")), reader.read(read(Long.MAX_VALUE, all())).scans().get(0));
            Files.write(layout, saved);
            writer.write(write(put("02", 2, "bb")));
            writer.compact();
            assertEquals(1, reader.stats().runCount()); // the compaction marker makes the reader reload
            Files.writeString(layout, "{\"body\":\"{}\",\"sha256\":\"wrong\"}");
            writer.write(write(put("03", 3, "cc")));
            assertThrows(IOException.class, () -> reader.read(read(Long.MAX_VALUE, all())));
        }
    }

    @Test public void pressureFlushBuildsOnALayoutSavedWithoutItsMarker() throws Exception {
        var path = temporary.newFolder().toPath();
        try (var store = new IndexStore(path, 1024)) {
            store.write(write(put("01", 1, "aa")));
            var current = Layout.load(path);
            // A publisher that saved this layout and stopped before appending its marker.
            var unmarked = new Layout(current.generation() + 1, current.position(),
                    current.logicalBytes(), current.flushBytes(), current.compactionReadBytes(), current.compactionWriteBytes(),
                    current.runs());
            unmarked.save(path);
            var large = new ArrayList<Protocol.Mutation>();
            for (int i = 0; i < 8; i++) large.add(put(String.format("%02x", 16 + i), 2, "bb"));
            // The background flush reloads the saved layout and builds on it instead of on this handle's copy.
            store.write(new Protocol.Write(large));
            awaitFlushed(store);
            var replaced = Layout.load(path);
            assertEquals(unmarked.generation() + 1, replaced.generation());
            assertTrue(replaced.runs().containsAll(unmarked.runs()));
            assertEquals(1, replaced.runs().size());
        }
        try (var reopened = new IndexStore(path, 1024)) {
            assertEquals(List.of(new Entry("01", 1, "aa")), reopened.read(read(1, all())).scans().get(0));
            assertEquals(9, reopened.read(read(2, all())).scans().get(0).size());
        }
    }

    @Test public void ownLayoutMarkerKeepsLaterReadsOffTheLayoutFile() throws Exception {
        var path = temporary.newFolder().toPath();
        try (var store = new IndexStore(path, 1024 * 1024); var other = new IndexStore(path, 1024 * 1024)) {
            store.write(write(put("01", 1, "aa")));
            store.flush();
            store.write(write(put("02", 2, "bb")));
            store.flush();
            assertEquals(1, store.compact().runCount()); // publishes a layout and its marker
            var layout = path.resolve("layout");
            byte[] saved = Files.readAllBytes(layout);
            Files.writeString(layout, "{\"body\":\"{}\",\"sha256\":\"wrong\"}");
            // This handle appended both layout markers itself, so it has nothing to reload.
            assertEquals(2, store.read(read(Long.MAX_VALUE, all())).scans().get(0).size());
            Files.write(layout, saved);
            other.write(write(put("03", 3, "cc")));
            Files.writeString(layout, "{\"body\":\"{}\",\"sha256\":\"wrong\"}");
            assertThrows(IOException.class, () -> store.read(read(Long.MAX_VALUE, all())));
        }
    }
}
