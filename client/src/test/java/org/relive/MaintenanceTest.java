package org.relive;

import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.TreeMap;
import java.util.UUID;

import static org.junit.Assert.*;

public class MaintenanceTest {
    @Rule public TemporaryFolder temporary = new TemporaryFolder();
    private MemoryMetaStore store;
    private MemoryObjectStore objects;
    private MetaStore.Shard shard;

    @Before public void initialize() throws IOException {
        store = new MemoryMetaStore();
        objects = new MemoryObjectStore();
        ReliveClient.initialize(config(ReliveClientConfig.Maintenance.DEFAULTS), store);
        shard = new MetaStore.Shard("demo", "a");
    }

    private ReliveClientConfig.Maintenance settings(int flushMinSegments, long sstBytes, int lowerMinRuns) {
        return settings(flushMinSegments, sstBytes, lowerMinRuns, 4);
    }

    private ReliveClientConfig.Maintenance settings(int flushMinSegments, long sstBytes, int lowerMinRuns, int readConcurrency) {
        return new ReliveClientConfig.Maintenance(flushMinSegments, 1L << 40, 1L << 40, 1L << 30, readConcurrency, 1L << 20,
                lowerMinRuns, 1L << 40, 1L << 30, sstBytes, 1_000_000, 60_000, 60_000, 0);
    }

    private ReliveClientConfig config(ReliveClientConfig.Maintenance maintenance) {
        var database = new ReliveClientConfig.Database("dynamodb", "unused", "ns", URI.create("http://127.0.0.1:1"), "us-east-1", null, null, null, 2000, 2);
        return new ReliveClientConfig(temporary.getRoot().toPath(), "demo", List.of("a"), database, 12, 500,
                SegmentFormat.MAX_PAYLOAD_BYTES, 64 * 1024, 1_000_000, 30_000, 64 << 20, 256 * 1024, null, maintenance);
    }

    private java.nio.file.Path storage() throws IOException {
        return temporary.getRoot().toPath().resolve(storageId().toString());
    }

    private ReliveClient client(ReliveClientConfig config) throws IOException { return ReliveClient.openExisting(config, store, objects, false); }

    /** A reader with the production layout age that primes no segment of its own. */
    private ReliveClient observer(ReliveClientConfig config) throws IOException {
        return ReliveClient.openExisting(config, store, objects, true);
    }

    /** Renews the shared entry so a second query exercises the replacement layout without waiting for its expiry. */
    private void refreshLayout() throws IOException {
        var reader = new LayoutReader(store, shard, 12, IoExecutor.POOL, new ClientMetrics(),
                new LayoutCache.Scope(store.location(), "demo", storageId(), "a"));
        try { reader.fresh(); }
        finally { reader.close(); }
    }

    private Layout layout() throws IOException {
        var layout = Layout.EMPTY;
        for (var event : store.events(shard, 0, store.head(shard).generation())) layout = layout.apply(event);
        return layout;
    }

    private Maintenance.ShardReport round(ReliveClientConfig.Maintenance settings) throws IOException {
        var report = Maintenance.runOnce(config(settings), Maintenance.Options.all(temporary.getRoot().toPath()), store, objects).get(0);
        assertNull(report.toString(), report.failure());
        return report;
    }

    private static final String[] KEYS = new String[40];
    static { for (int i = 0; i < KEYS.length; i++) KEYS[i] = String.format("%04x", i * 3); }

    /** Random writes, replays and deletions by several clients, so segments from different owners interleave. */
    private TreeMap<String, TreeMap<Long, String>> write(int clients, int requests, long firstTs, Random random, ReliveClientConfig config) throws IOException {
        var expected = new TreeMap<String, TreeMap<Long, String>>();
        var opened = new ArrayList<SealedFixtureWriter>();
        for (int c = 0; c < clients; c++)
            opened.add(new SealedFixtureWriter(storage(), store, shard, config.segmentBytes()));
        long ts = firstTs;
        for (int r = 0; r < requests; r++) {
            ts++;
            var mutations = new ArrayList<Protocol.Mutation>();
            for (int i = 0; i < 20; i++) {
                var key = KEYS[random.nextInt(KEYS.length)];
                if (expected.computeIfAbsent(key, k -> new TreeMap<>()).containsKey(ts)) continue;
                var value = random.nextInt(8) == 0 ? null : "%02x".formatted(random.nextInt(256)).repeat(200 + random.nextInt(200));
                expected.get(key).put(ts, value);
                mutations.add(new Protocol.Mutation(key, ts, value));
            }
            if (mutations.isEmpty()) continue;
            var client = opened.get(random.nextInt(clients));
            client.write(mutations);
            if (random.nextInt(4) == 0) client.write(mutations); // CDC replay of the same event.
        }
        for (var writer : opened) writer.close();
        return expected;
    }

    /** Every snapshot equals the independently computed model: newest version at or below ts, tombstones hidden. */
    private void verify(ReliveClientConfig config, TreeMap<String, TreeMap<Long, String>> expected, long maxTs) throws IOException {
        try (var reader = observer(config)) {
            for (long ts : new long[]{0, 3, maxTs / 2, maxTs}) {
                var scan = new Protocol.Scan(null, false, null, false, false, 0);
                var found = new TreeMap<String, String>();
                reader.stream("a", new Protocol.Read(ts, List.of(scan)), new ReliveClient.ReadSink() {
                    @Override public void begin(long readTs, int scans) {}
                    @Override public void entry(int number, Protocol.Entry entry) { found.put(entry.key(), entry.ts() + ":" + entry.value()); }
                });
                var model = new TreeMap<String, String>();
                for (var key : expected.keySet()) {
                    var version = expected.get(key).floorEntry(ts);
                    if (version != null && version.getValue() != null) model.put(key, version.getKey() + ":" + version.getValue());
                }
                assertEquals("ts " + ts, model, found);
                // Point reads choose their files by descriptors and Bloom filters, separately from scans.
                for (var key : KEYS) {
                    var point = new ArrayList<String>();
                    reader.stream("a", new Protocol.Read(ts, List.of(new Protocol.Scan(key, true, key, true, false, 1))),
                            new ReliveClient.ReadSink() {
                                @Override public void begin(long readTs, int scans) {}
                                @Override public void entry(int number, Protocol.Entry entry) { point.add(entry.ts() + ":" + entry.value()); }
                            });
                    assertEquals("ts " + ts + " key " + key, model.containsKey(key) ? List.of(model.get(key)) : List.of(), point);
                }
            }
            var bounded = new TreeMap<String, String>();
            reader.stream("a", new Protocol.Read(maxTs, List.of(new Protocol.Scan(KEYS[5], true, KEYS[20], false, true, 7))),
                    new ReliveClient.ReadSink() {
                        @Override public void begin(long readTs, int scans) {}
                        @Override public void entry(int number, Protocol.Entry entry) { bounded.put(entry.key(), entry.value()); }
                    });
            var model = new ArrayList<String>();
            for (int i = 19; i >= 5 && model.size() < 7; i--) {
                var version = expected.getOrDefault(KEYS[i], new TreeMap<>()).floorEntry(maxTs);
                if (version != null && version.getValue() != null) model.add(KEYS[i]);
            }
            assertEquals(model.stream().sorted().toList(), List.copyOf(bounded.keySet()));
        }
    }
    private UUID storageId() throws IOException { return store.catalog("demo").orElseThrow().storageId(); }

    @Test public void flushAndLowerPreserveEverySnapshot() throws Exception {
        var settings = settings(1, 100_000, 2);
        var config = config(settings);
        var random = new Random(7);
        var expected = write(3, 40, 0, random, config);
        verify(config, expected, 40);
        for (int round = 0; round < 4; round++) {
            var later = write(2, 10, 40 + round * 10, random, config);
            later.forEach((key, versions) -> expected.computeIfAbsent(key, k -> new TreeMap<>()).putAll(versions));
            var report = round(settings);
            assertEquals(report.toString(), 0, report.segments().sealed());
            verify(config, expected, 50 + round * 10);
        }
        var layout = layout();
        assertEquals(0, layout.segments().size());
        assertTrue(layout.level0().size() < 2);
        assertTrue(layout.level1().size() >= 2);
        var runs = new ArrayList<>(layout.level1());
        runs.sort(java.util.Comparator.comparing(Layout.Run::lower));
        for (int i = 1; i < runs.size(); i++) assertTrue(runs.get(i - 1).upper().compareTo(runs.get(i).lower()) < 0);
        // Level-1 objects are complete and distinct; each opened object matches its layout entry.
        for (var run : runs) assertNotNull(objects.objects.get(ReliveClient.objectName(storageId(), run.id())));
    }

    private static Layout.Run file(int level, long size, String lower, String upper) {
        return new Layout.Run(UUID.randomUUID(), level, size, 1, lower, upper, 0, 1);
    }

    @Test public void onlyJoinContainedBatchesThatWouldRewriteTheSameLargeInputs() {
        var older = List.of(file(1, 500, "10", "30"), file(1, 500, "60", "90"));
        var first = file(0, 100, "10", "90");
        var second = file(0, 95, "25", "70");
        var queue = List.of(first, second, file(0, 90, "30", "60"));
        var chosen = Maintenance.select(queue, older, 100, 195);
        assertEquals(queue.subList(0, 2), chosen.level0());
        assertEquals(older, chosen.level1());
        assertEquals(1, chosen.inputs().joinedFiles());
        assertEquals(195, chosen.inputs().level0Bytes());
        assertEquals(1000, chosen.inputs().level1Bytes());
        assertEquals(1000, chosen.inputs().level0().get(1).overlappingBytes());
        for (long cap : List.of(100L, 194L))
            assertEquals(List.of(first), Maintenance.select(queue, older, 100, cap).level0());
        for (var other : List.of(file(0, 95, "09", "70"), file(0, 95, "20", "50")))
            assertEquals(List.of(first), Maintenance.select(List.of(first, other), older, 100, 200).level0());
        assertEquals(1, Maintenance.select(queue, List.of(file(1, 10, "30", "60")), 100, 200).level0().size());
        assertEquals(1, Maintenance.select(queue, older, 10, 20).level0().size());
        var gap = Maintenance.select(List.of(file(0, 1, "05", "09"), file(0, 1, "91", "99")), older, 2, 2);
        assertEquals(1000, gap.inputs().gapBytes());
    }

    @Test public void joiningOverlappingBatchesPreservesSnapshotsAndWritesFewerBytes() throws Exception {
        long separate = lowerRepeatedRange(false);
        initialize(); // Fresh catalog, storage ID and object store for the same deterministic history.
        long together = lowerRepeatedRange(true);
        assertTrue(together + " >= " + separate, together < separate);
    }

    private long lowerRepeatedRange(boolean join) throws Exception {
        var settings = settings(1, 1 << 16, 1);
        var config = config(settings);
        var random = new Random(71);
        var expected = write(1, 180, 0, random, config);
        round(settings);
        for (int i = 0; i < 2; i++) {
            var later = write(1, 12, 180 + 12 * i, random, config);
            later.forEach((key, versions) -> expected.computeIfAbsent(key, k -> new TreeMap<>()).putAll(versions));
            var flush = Maintenance.runOnce(config,
                    new Maintenance.Options(List.of(), temporary.getRoot().toPath(), true, false, false),
                    store, objects).get(0);
            assertNull(flush.failure());
        }
        var runs = layout().level0();
        assertEquals(2, runs.size());
        long target = runs.stream().mapToLong(Layout.Run::bytes).max().orElseThrow();
        var limits = new ReliveClientConfig.Maintenance(1, 1L << 40, 1L << 40, 1L << 30, 4, 1L << 20,
                1, 1L << 40, join ? 2 * target : target, 1 << 16, 1_000_000, 60_000, 60_000, 0, target);
        var tasks = round(limits).tasks();
        assertEquals(join ? 1 : 2, tasks.size());
        assertEquals(join ? 1 : 0, tasks.get(0).selection().joinedFiles());
        assertTrue(layout().level0().isEmpty());
        verify(config, expected, 204);
        assertEquals(expected.values().stream().mapToLong(TreeMap::size).sum(),
                layout().level1().stream().mapToLong(Layout.Run::rows).sum());
        return tasks.stream().mapToLong(Maintenance.Task::outputBytes).sum();
    }

    @Test public void aLoweringBatchIsBoundedByItsLevel0BytesSoLevel1IsRewrittenOncePerBatch() throws Exception {
        var settings = settings(1, 1 << 16, 1);
        var config = config(settings);
        var random = new Random(11);
        // Level 1 first, larger than the later batch.
        var expected = write(2, 300, 0, random, config);
        round(settings);
        assertTrue(layout().level0().isEmpty());
        long level1Bytes = layout().level1().stream().mapToLong(Layout.Run::bytes).sum();
        // Then several level-0 runs from separate flushes, without lowering.
        var later = write(2, 60, 1000, random, config);
        later.forEach((key, versions) -> expected.computeIfAbsent(key, k -> new TreeMap<>()).putAll(versions));
        var flushOnly = new ReliveClientConfig.Maintenance(1, 1L << 40, 1L << 40, 64 * 1024, 4, 1L << 20, 1, 1L << 40, 1L << 30,
                1 << 16, 1_000_000, 60_000, 60_000, 0);
        var flushed = Maintenance.runOnce(config(flushOnly), new Maintenance.Options(List.of(), temporary.getRoot().toPath(), true, false, false),
                store, objects).get(0);
        assertNull(flushed.failure());
        var level0 = layout().level0();
        long level0Bytes = level0.stream().mapToLong(Layout.Run::bytes).sum();
        assertTrue(level0.toString(), level0.size() >= 3);
        assertTrue(level0Bytes + " < " + level1Bytes, level0Bytes < level1Bytes);
        // A limit that level 1 alone exceeds: every level-0 run still goes down in one batch, rewriting level 1 once.
        var limited = new ReliveClientConfig.Maintenance(1, 1L << 40, 1L << 40, 1L << 30, 4, 1L << 20, 1, 1L << 40, level0Bytes,
                1 << 16, 1_000_000, 60_000, 60_000, 0);
        int level1Runs = layout().level1().size();
        var report = round(limited);
        var lowers = report.tasks().stream().filter(task -> task.kind().equals("lower")).toList();
        assertEquals(report.toString(), 1, lowers.size());
        assertEquals(level0.size() + level1Runs, lowers.get(0).inputs());
        assertTrue(layout().level0().isEmpty());
        verify(config, expected, 1060);
    }

    private static TreeMap<String, String> scanAll(ReliveClient reader, long ts) throws IOException {
        var found = new TreeMap<String, String>();
        reader.stream("a", new Protocol.Read(ts, List.of(new Protocol.Scan(null, false, null, false, false, 0))),
                new ReliveClient.ReadSink() {
                    @Override public void begin(long readTs, int scans) {}
                    @Override public void entry(int number, Protocol.Entry entry) { found.put(entry.key(), entry.ts() + ":" + entry.value()); }
                });
        return found;
    }

    private static TreeMap<String, String> model(TreeMap<String, TreeMap<Long, String>> expected, long ts) {
        var model = new TreeMap<String, String>();
        for (var key : expected.keySet()) {
            var version = expected.get(key).floorEntry(ts);
            if (version != null && version.getValue() != null) model.put(key, version.getKey() + ":" + version.getValue());
        }
        return model;
    }

    /** An in-flight query keeps its selected files through maintenance; renewal then exposes the replacement layout. */
    @Test public void inFlightReadsKeepTheirFilesThroughMaintenance() throws Exception {
        var settings = settings(1, 100_000, 1);
        var config = config(settings);
        var expected = write(3, 30, 0, new Random(11), config);
        try (var reader = client(config)) {
            var before = layout();
            var found = new TreeMap<String, String>();
            reader.stream("a", new Protocol.Read(30, List.of(new Protocol.Scan(null, false, null, false, false, 0))),
                    new ReliveClient.ReadSink() {
                        @Override public void begin(long readTs, int scans) {
                            try {
                                var report = round(settings);
                                assertTrue(report.toString(), report.tasks().stream().anyMatch(task -> task.kind().equals("flush")));
                                assertTrue(report.toString(), report.tasks().stream().anyMatch(task -> task.kind().equals("lower")));
                                assertNotEquals(before.generation(), layout().generation());
                            } catch (IOException failure) { throw new java.io.UncheckedIOException(failure); }
                        }
                        @Override public void entry(int number, Protocol.Entry entry) {
                            found.put(entry.key(), entry.ts() + ":" + entry.value());
                        }
                    });
            assertEquals(model(expected, 30), found);
            assertTrue(reader.stats().reads().get("accessed_sealed") > 0);
            assertEquals(0L, (long) reader.stats().reads().get("accessed_level1"));
            refreshLayout();
            for (long ts : new long[]{0, 10, 30}) assertEquals("ts " + ts, model(expected, ts), scanAll(reader, ts));
            assertTrue(reader.stats().reads().get("accessed_level1") > 0);
        }
    }

    @Test public void maintenanceLeavesActiveSegmentsAndConcurrentLayoutChangesAlone() throws Exception {
        var settings = settings(1, 100_000, 100);
        var config = config(settings);
        var random = new Random(3);
        var expected = write(2, 10, 0, random, config);
        try (var writer = client(config)) {
            writer.write("a", new Protocol.Write(List.of(new Protocol.Mutation("ff00", 11, "aa"))));
            expected.computeIfAbsent("ff00", k -> new TreeMap<>()).put(11L, "aa");
            // The flush publication races a registration and a seal: contention makes it re-read the layout.
            store.inject(MemoryMetaStore.Fault.CONTENTION);
            var report = round(settings);
            assertEquals(1, report.segments().active());
            // Only the active segment and the writer's READY spare remain.
            assertEquals(1, layout().segments().stream().filter(segment -> !segment.ready()).count());
            verify(config, expected, 11);
        }
        verify(config, expected, 11);
        assertEquals(0, round(settings).segments().sealed());
        verify(config, expected, 11);
    }

    @Test public void anUnknownPublicationOutcomeIsNotRepeated() throws Exception {
        var settings = settings(1, 100_000, 100);
        var config = config(settings);
        var expected = write(1, 6, 0, new Random(5), config);
        long before = store.generation(shard);
        store.inject(MemoryMetaStore.Fault.UNKNOWN_APPLIED);
        var report = round(settings);
        assertEquals(List.of("flush"), report.tasks().stream().map(Maintenance.Task::kind).toList());
        assertEquals("the flush is one layout event", before + 1, store.generation(shard));
        verify(config, expected, 6);
    }

    @Test public void aSupersededMaintainerCannotPublish() throws Exception {
        var settings = settings(1, 100_000, 100);
        var config = config(settings);
        var expected = write(1, 6, 0, new Random(5), config);
        long before = store.generation(shard);
        var lease = store.acquire(shard, "old", 1_000).orElseThrow();
        store.advance(2_000);
        // The old maintainer's work is still running when another one takes the shard.
        assertTrue(store.acquire(shard, "new", 60_000).isPresent());
        assertThrows(MetaStore.LeaseLost.class, () -> store.append(shard, before, new LayoutEvent.Flush(
                UUID.randomUUID(), UUID.randomUUID(), List.of(), List.of(), 1), lease));
        assertEquals(before, store.generation(shard));
        store.release(store.acquire(shard, "new", 60_000).orElseThrow());
        assertEquals(0, round(settings).segments().sealed());
        verify(config, expected, 6);
    }

    @Test public void aMaintainerThatLosesItsTokenMidTaskPublishesNothing() throws Exception {
        var settings = settings(1, 100_000, 1);
        var config = config(settings);
        var expected = write(1, 6, 0, new Random(19), config);
        round(settings(1, 100_000, 100));
        long before = store.generation(shard);
        var stealing = new MemoryObjectStore() {
            @Override public void put(String key, Path file) throws IOException {
                super.put(key, file);
                store.advance(1_000_000);
                assertTrue(store.acquire(shard, "thief", 60_000).isPresent());
            }
        };
        var report = Maintenance.runOnce(config(settings), Maintenance.Options.all(temporary.getRoot().toPath()), store, stealing).get(0);
        assertTrue(String.valueOf(report.failure()), report.failure().contains("lease"));
        assertEquals("nothing was published", before, store.generation(shard));
        assertEquals(1, stealing.objects.size());
        verify(config, expected, 6);
        store.release(store.acquire(shard, "thief", 60_000).orElseThrow());
        objects.objects.putAll(stealing.objects);
        assertTrue(round(settings).level1().runs() >= 1);
        verify(config, expected, 6);
    }

    @Test public void failedOpenAfterUploadKeepsOldLayoutAndRetirementsUntilRetry() throws Exception {
        var fault = new MemoryObjectStore() {
            boolean armed;
            int uploaded;
            @Override public void put(String key, Path file) throws IOException {
                super.put(key, file);
                if (armed) uploaded++;
            }
            @Override public SortedRun.Input open(String key, long bytes) throws IOException {
                if (armed && uploaded > 0) throw new IOException("late open after upload");
                return super.open(key, bytes);
            }
        };
        objects = fault;
        var settings = settings(1, 70_000, 1);
        var config = config(settings);
        var random = new Random(17);
        var expected = write(2, 160, 0, random, config);
        round(settings);
        assertTrue(layout().level1().size() >= 4);
        write(1, 12, 160, random, config).forEach((key, versions) ->
                expected.computeIfAbsent(key, k -> new TreeMap<>()).putAll(versions));
        var root = temporary.getRoot().toPath();
        var flush = new Maintenance.Options(List.of(), root, true, false, false);
        assertNull(Maintenance.runOnce(config, flush, store, objects).get(0).failure());
        var before = layout();
        assertFalse(before.level0().isEmpty());
        var retirements = store.retirements(shard);
        int originals = objects.objects.size();

        fault.armed = true;
        var failed = Maintenance.runOnce(config, Maintenance.Options.all(root), store, objects).get(0);
        fault.armed = false;
        assertTrue(failed.toString(), failed.failure() != null && failed.failure().contains("late open after upload"));
        assertTrue(fault.uploaded > 0);
        assertEquals(originals + fault.uploaded, objects.objects.size());
        assertEquals(before.generation(), store.generation(shard));
        assertEquals(before.level0(), layout().level0());
        assertEquals(before.level1(), layout().level1());
        assertEquals(retirements, store.retirements(shard));
        refreshLayout();
        verify(config, expected, 172);
        assertEquals(0, round(settings).level0().runs());
        refreshLayout();
        verify(config, expected, 172);
    }

    @Test public void aFailedUploadLeavesInputsAndOrphansThatLaterRoundsTolerate() throws Exception {
        var settings = settings(1, 100_000, 2);
        var config = config(settings);
        var expected = write(2, 30, 0, new Random(11), config);
        round(settings(1, 100_000, 100));
        objects.failPuts.set(1);
        var failed = Maintenance.runOnce(config(settings(1, 70_000, 1)), Maintenance.Options.all(temporary.getRoot().toPath()), store, objects).get(0);
        assertNotNull(failed.toString(), failed.failure());
        verify(config, expected, 30);
        var orphans = objects.objects.size();
        var report = round(settings(1, 70_000, 1));
        assertTrue(report.level0().runs() == 0);
        assertTrue("uploads that were not published may remain", objects.objects.size() >= orphans);
        verify(config, expected, 30);
    }

    @Test public void readersKeepTheirSnapshotWhileItsFilesAreReplaced() throws Exception {
        var settings = settings(1, 100_000, 100);
        var config = config(settings);
        var expected = write(1, 8, 0, new Random(13), config);
        try (var reader = client(config)) {
            var entries = new ArrayList<Protocol.Entry>();
            reader.stream("a", new Protocol.Read(8, List.of(new Protocol.Scan(null, false, null, false, false, 0))),
                    new ReliveClient.ReadSink() {
                        @Override public void begin(long ts, int scans) {
                            try { assertEquals(0, round(settings).segments().sealed()); }
                            catch (IOException error) { throw new AssertionError(error); }
                        }
                        @Override public void entry(int scan, Protocol.Entry entry) { entries.add(entry); }
                    });
            assertEquals(expected.values().stream().filter(versions -> versions.floorEntry(8L) != null && versions.floorEntry(8L).getValue() != null).count(), entries.size());
            verify(config, expected, 8);
        }
    }

    @Test public void nothingToDoExitsWithoutChangingTheLayout() throws Exception {
        var settings = settings(10, 100_000, 100);
        var config = config(settings);
        write(1, 1, 0, new Random(17), config);
        long before = store.generation(shard);
        var report = round(settings);
        assertEquals(List.of(), report.tasks());
        assertEquals(before, store.generation(shard));
        assertTrue(report.leased());
        // A busy shard is skipped, not queued.
        store.acquire(shard, "someone", 60_000);
        assertFalse(Maintenance.runOnce(config, Maintenance.Options.all(temporary.getRoot().toPath()), store, objects).get(0).leased());
    }

    @Test public void conflictingCopiesBlockPublicationAndAreReported() throws Exception {
        var settings = settings(1, 100_000, 100);
        var config = config(settings);
        try (var client = client(config)) {
            client.write("a", new Protocol.Write(List.of(new Protocol.Mutation("01", 5, "aa"))));
            client.write("a", new Protocol.Write(List.of(new Protocol.Mutation("01", 5, "bb"))));
        }
        var report = Maintenance.runOnce(config, Maintenance.Options.all(temporary.getRoot().toPath()), store, objects).get(0);
        assertTrue(String.valueOf(report.failure()), report.failure().contains("Conflicting values"));
        assertEquals(1, layout().segments().stream().filter(segment -> segment.rows() > 0).count());
        assertEquals(0, layout().level0().size());
    }

    /** Every row of every level-0 run in key order; runs of one flush cover disjoint key ranges. */
    private List<String> level0Rows(MemoryMetaStore from) throws IOException {
        var layout = Layout.EMPTY;
        for (var event : from.events(shard, 0, from.head(shard).generation())) layout = layout.apply(event);
        var rows = new ArrayList<String>();
        var directory = temporary.getRoot().toPath().resolve(from.catalog("demo").orElseThrow().storageId().toString());
        var runs = new ArrayList<>(layout.level0());
        runs.sort(java.util.Comparator.comparing(Layout.Run::lower));
        for (int i = 0; i < runs.size(); i++) {
            var ref = runs.get(i);
            if (i > 0) assertTrue(runs.get(i - 1).upper().compareTo(ref.lower()) < 0);
            try (var run = new SortedRun(new SortedRun.FileInput(directory.resolve(ref.id() + ".sst"), ref.bytes(), new CfsIo()))) {
                var all = run.rows(null, false, null, false, false);
                long count = 0;
                for (SortedRun.Row row; (row = all.next()) != null; count++) rows.add(row.key() + "@" + row.ts() + "=" + row.value());
                assertEquals(ref.rows(), count);
            }
        }
        return rows;
    }

    @Test public void parallelAndSerialFlushesWriteTheSameRuns() throws Exception {
        var outputs = new ArrayList<List<String>>();
        for (int concurrency : new int[]{1, 8}) {
            store = new MemoryMetaStore();
            var settings = settings(1, 70_000, 100, concurrency);
            var config = config(settings);
            ReliveClient.initialize(config, store);
            // The same requests by one client produce segments of the same contents in both stores.
            var expected = write(1, 60, 0, new Random(23), config);
            var report = round(settings);
            assertEquals(report.toString(), "flush", report.tasks().get(0).kind());
            assertTrue(report.toString(), layout().level0().size() > 1);
            var phases = report.tasks().get(0).phases();
            assertEquals(concurrency, (long) phases.get("concurrency"));
            // Partitions are bounded by the output size, so a parallel flush writes no more, smaller SSTs.
            assertTrue(phases.toString(), phases.get("partitions") <= Math.min(concurrency, report.tasks().get(0).inputBytes() / 70_000 + 1));
            verify(config, expected, 60);
            outputs.add(level0Rows(store));
        }
        assertEquals(outputs.get(0), outputs.get(1));
    }

    @Test public void aFlushKeepsItsInputsWhileOtherWritersChangeTheLayout() throws Exception {
        var settings = settings(1, 100_000, 100, 4);
        var config = config(settings);
        var expected = write(2, 12, 0, new Random(29), config);
        long before = store.generation(shard);
        UUID active = UUID.randomUUID(), ready = UUID.randomUUID(), sealed = UUID.randomUUID();
        SegmentWriter.create(storage(), active).close();
        SegmentWriter.create(storage(), ready).close();
        SegmentWriter.create(storage(), sealed).close();
        store.beforeAppend = (target, event) -> {
            if (!(event instanceof LayoutEvent.Flush)) return;
            store.beforeAppend = null;
            // Between the flush's reads and its publication, another writer registers, activates and seals files.
            store.land(target, new LayoutEvent.Ready(UUID.randomUUID(), active, "other", 1));
            store.land(target, new LayoutEvent.Ready(UUID.randomUUID(), sealed, "other", 1));
            store.land(target, new LayoutEvent.Rotate(UUID.randomUUID(), "other", List.of(), active, 2));
            store.land(target, new LayoutEvent.Seal(UUID.randomUUID(), "other", List.of(LayoutEvent.Sealed.empty(sealed)), 3));
            store.land(target, new LayoutEvent.Ready(UUID.randomUUID(), ready, "other", 4));
        };
        var report = Maintenance.runOnce(config, new Maintenance.Options(List.of(), temporary.getRoot().toPath(), true, false, false),
                store, objects).get(0);
        assertNull(report.toString(), report.failure());
        // The first flush publishes its fixed inputs after the concurrent events; the next task takes the new sealed file.
        assertEquals(report.toString(), List.of("flush", "flush"), report.tasks().stream().map(Maintenance.Task::kind).toList());
        var layout = layout();
        assertEquals("five concurrent events and two flushes", before + 7, layout.generation());
        assertTrue(layout.segment(active).active());
        assertTrue(layout.segment(ready).ready());
        assertNull(layout.segment(sealed));
        assertEquals(2, layout.segments().size());
        verify(config, expected, 12);
    }

    @Test public void aMaintainerThatLosesItsTokenDuringAParallelFlushPublishesNothing() throws Exception {
        var settings = settings(1, 100_000, 100, 4);
        var config = config(settings);
        var expected = write(2, 8, 0, new Random(31), config);
        long before = store.generation(shard);
        store.beforeAppend = (target, event) -> {
            if (!(event instanceof LayoutEvent.Flush)) return;
            store.beforeAppend = null;
            store.advance(1_000_000);
            assertTrue(store.acquire(target, "thief", 60_000).isPresent());
        };
        var report = Maintenance.runOnce(config, Maintenance.Options.all(temporary.getRoot().toPath()), store, objects).get(0);
        assertTrue(String.valueOf(report.failure()), report.failure().contains("lease"));
        assertEquals("nothing was published", before, store.generation(shard));
        verify(config, expected, 8);
    }

    @Test public void aCorruptSealedSegmentFailsItsFlush() throws Exception {
        var settings = settings(1, 100_000, 100, 4);
        var config = config(settings);
        write(1, 4, 0, new Random(37), config);
        var segment = layout().segments().stream().filter(candidate -> candidate.rows() > 0).findFirst().orElseThrow();
        try (var channel = java.nio.channels.FileChannel.open(SegmentWriter.path(storage(), segment.id()), java.nio.file.StandardOpenOption.WRITE)) {
            channel.write(java.nio.ByteBuffer.wrap(new byte[]{0x7f}), segment.length() - 6);
            channel.force(true);
        }
        long before = store.generation(shard);
        var report = Maintenance.runOnce(config, Maintenance.Options.all(temporary.getRoot().toPath()), store, objects).get(0);
        assertTrue(String.valueOf(report.failure()), report.failure().contains("Corrupt segment record"));
        assertEquals(before, store.generation(shard));
    }

    /** Every visible entry of a scan in its order, so a repeated or missing key shows. */
    private static List<String> entries(ReliveClient reader, long ts, Protocol.Scan scan) throws IOException {
        var found = new ArrayList<String>();
        reader.stream("a", new Protocol.Read(ts, List.of(scan)), new ReliveClient.ReadSink() {
            @Override public void begin(long readTs, int scans) {}
            @Override public void entry(int number, Protocol.Entry entry) { found.add(entry.key() + "@" + entry.ts() + "=" + entry.value()); }
        });
        return found;
    }

    private static List<String> model(TreeMap<String, TreeMap<Long, String>> expected, long ts, Protocol.Scan scan) {
        java.util.NavigableMap<String, TreeMap<Long, String>> range = expected;
        if (scan.lower() != null) range = range.tailMap(scan.lower(), scan.lowerInclusive());
        if (scan.upper() != null) range = range.headMap(scan.upper(), scan.upperInclusive());
        var keys = new ArrayList<>(range.keySet());
        if (scan.descending()) java.util.Collections.reverse(keys);
        var model = new ArrayList<String>();
        for (var key : keys) {
            var version = expected.get(key).floorEntry(ts);
            if (version != null && version.getValue() != null) model.add(key + "@" + version.getKey() + "=" + version.getValue());
        }
        return model;
    }

    /** Point reads at each output's first and last keys, and scans from one output into the next, against the model. */
    private void readAcross(ReliveClientConfig config, TreeMap<String, TreeMap<Long, String>> expected, long maxTs, List<Layout.Run> runs)
            throws IOException {
        var sorted = new ArrayList<>(runs);
        sorted.sort(java.util.Comparator.comparing(Layout.Run::lower));
        try (var reader = client(config)) {
            for (long ts : new long[]{maxTs / 2, maxTs}) {
                for (var run : sorted) for (var key : List.of(run.lower(), run.upper())) {
                    var scan = new Protocol.Scan(key, true, key, true, false, 1);
                    assertEquals(model(expected, ts, scan), entries(reader, ts, scan));
                }
                for (int i = 1; i < sorted.size(); i++) for (boolean descending : new boolean[]{false, true}) {
                    var scan = new Protocol.Scan(sorted.get(i - 1).upper(), true, sorted.get(i).lower(), true, descending, 0);
                    assertEquals(model(expected, ts, scan), entries(reader, ts, scan));
                    var wide = new Protocol.Scan(sorted.get(i - 1).lower(), false, sorted.get(i).upper(), false, descending, 0);
                    assertEquals(model(expected, ts, wide), entries(reader, ts, wide));
                }
            }
            // A point read needs at most the one level-1 run whose range holds its key.
            long before = reader.stats().reads().get("candidate_level1"), scans = reader.stats().reads().get("scans");
            for (var key : KEYS) entries(reader, maxTs, new Protocol.Scan(key, true, key, true, false, 1));
            assertTrue(reader.stats().reads().get("candidate_level1") - before <= reader.stats().reads().get("scans") - scans);
        }
    }

    @Test public void outputsCutAtKeyBoundariesAreReadAcrossWithoutGapsOrRepeats() throws Exception {
        var settings = settings(1, 1 << 16, 2);
        var config = config(settings);
        var random = new Random(47);
        var expected = write(2, 60, 0, random, config);
        round(settings(1, 1 << 16, 100));
        var flushed = layout().level0();
        assertTrue(flushed.toString(), flushed.size() > 2);
        // Outputs of one flush hold disjoint key ranges.
        level0Rows(store);
        readAcross(config, expected, 60, flushed);
        var later = write(1, 20, 60, random, config);
        later.forEach((key, versions) -> expected.computeIfAbsent(key, k -> new TreeMap<>()).putAll(versions));
        round(settings);
        var lowered = layout();
        assertEquals(0, lowered.level0().size());
        assertTrue(lowered.toString(), lowered.level1().size() > 2);
        readAcross(config, expected, 80, lowered.level1());
        verify(config, expected, 80);
    }

    @Test public void aQueryKeepsTheLayoutItReadWhileSealsAndFlushesArePublished() throws Exception {
        var settings = settings(1, 100_000, 100);
        var config = config(settings);
        var hook = new java.util.concurrent.atomic.AtomicReference<Runnable>();
        store = new MemoryMetaStore() {
            // Runs the hook once, after the events of a layout read were served and before that read returns.
            @Override public List<LayoutEvent> events(MetaStore.Shard target, long after, long through) throws java.io.IOException {
                var events = super.events(target, after, through);
                var publish = hook.getAndSet(null);
                if (publish != null) publish.run();
                return events;
            }
        };
        ReliveClient.initialize(config, store);
        var expected = write(2, 12, 0, new Random(59), config);
        // The writer is another process: its publications from inside the reader's layout read must not wait on the
        // reader's layout refresh, as one process's would.
        store.location = "writer";
        var open = client(config);
        store.location = store;
        open.write("a", new Protocol.Write(List.of(new Protocol.Mutation("ff00", 13, "aa"))));
        expected.computeIfAbsent("ff00", k -> new TreeMap<>()).put(13L, "aa");
        // The writer's spare registration reads the layout too; the hook is armed for the reader only.
        long waited = System.nanoTime();
        while (layout().segments().stream().noneMatch(Layout.Segment::ready)) {
            assertTrue("the spare is registered", System.nanoTime() - waited < 10_000_000_000L);
            Thread.sleep(10);
        }
        var all = new Protocol.Scan(null, false, null, false, false, 0);
        try (var reader = observer(config)) {
            long before = store.generation(shard);
            hook.set(() -> {
                // The writer seals its active segment and maintenance flushes every sealed one.
                open.close();
                try { round(settings); } catch (IOException failure) { throw new AssertionError(failure); }
            });
            assertEquals(model(expected, 13, all), entries(reader, 13, all));
            assertTrue("a seal and a flush were published", store.generation(shard) >= before + 2);
            var first = reader.stats().reads();
            assertTrue(first.toString(), first.get("candidate_sealed") > 0 && first.get("candidate_active") == 1 && first.get("candidate_level0") == 0);
            refreshLayout();
            assertEquals(model(expected, 13, all), entries(reader, 13, all));
            var second = reader.stats().reads();
            assertTrue(second.toString(), second.get("candidate_level0") > 0 && second.get("candidate_sealed") == first.get("candidate_sealed"));
        }
        verify(config, expected, 13);
    }

    @Test public void aFlushRejectsSealStatisticsThatContradictItsRecords() throws Exception {
        var settings = settings(1, 100_000, 100);
        var id = UUID.randomUUID();
        long length;
        try (var file = SegmentWriter.create(storage(), id)) {
            file.append(SegmentFormat.encode(List.of(new SortedRun.Row("15", 5, "aa"), new SortedRun.Row("25", 5, "bb"))),
                    2, 5, 5, "15", "25", new ClientMetrics());
            length = file.durable();
        }
        store.land(shard, new LayoutEvent.Ready(UUID.randomUUID(), id, "other", 1));
        store.land(shard, new LayoutEvent.Rotate(UUID.randomUUID(), "other", List.of(), id, 2));
        store.land(shard, new LayoutEvent.Seal(UUID.randomUUID(), "other", List.of(new LayoutEvent.Sealed(id, length, 2, 5, 5, "15", "20")), 3));
        long before = store.generation(shard);
        var report = Maintenance.runOnce(config(settings), Maintenance.Options.all(temporary.getRoot().toPath()), store, objects).get(0);
        assertTrue(String.valueOf(report.failure()), report.failure().contains("statistics differ"));
        assertEquals(before, store.generation(shard));
    }

    @Test public void anSstWhoseDescriptorDiffersFromItsFileFailsReads() throws Exception {
        var settings = settings(1, 100_000, 100);
        var config = config(settings);
        var expected = write(1, 6, 0, new Random(53), config);
        round(settings);
        var published = layout().level0().get(0);
        var copy = UUID.randomUUID();
        java.nio.file.Files.copy(storage().resolve(published.id() + ".sst"), storage().resolve(copy + ".sst"));
        // The copy's descriptor claims a smaller first key than the file holds.
        assertTrue("00".compareTo(published.lower()) < 0);
        store.land(shard, new LayoutEvent.Flush(UUID.randomUUID(), UUID.randomUUID(), List.of(), List.of(new Layout.Run(copy, 0,
                published.bytes(), published.rows(), "00", published.upper(), published.minTs(), published.maxTs())), 4));
        try (var reader = client(config)) {
            var failure = assertThrows(IOException.class, () -> entries(reader, 6, new Protocol.Scan(null, false, null, false, false, 0)));
            assertTrue(failure.getMessage(), failure.getMessage().contains("differs from its layout"));
        }
        assertFalse(expected.isEmpty());
    }

    @Test public void writesDoNotWaitForMaintenance() throws Exception {
        var settings = settings(1, 100_000, 100);
        var config = config(settings);
        // Another maintainer holds the shard, so nothing is flushed while the writer rotates many times.
        store.acquire(shard, "busy", 3_600_000);
        var expected = write(1, 60, 0, new Random(41), config);
        var layout = layout();
        assertTrue(layout.toString(), layout.segments().stream().filter(segment -> segment.sealed() && segment.rows() > 0).count() > 3);
        assertEquals(0, layout.level0().size());
        assertFalse(Maintenance.runOnce(config, Maintenance.Options.all(temporary.getRoot().toPath()), store, objects).get(0).leased());
        verify(config, expected, 60);
    }

    private Maintenance.ShardReport distributed(ReliveClientConfig.Maintenance settings,
                                                MaintenanceDispatch.Transport transport, int attempts) throws IOException {
        return Maintenance.runOnce(config(settings), Maintenance.Options.all(temporary.getRoot().toPath()),
                store, objects, new MaintenanceDispatch(transport, 1, 4, attempts)).get(0);
    }

    private String worker(String request, long remaining) throws IOException {
        var root = temporary.getRoot().toPath();
        return MaintenanceDispatch.runWorker(Protocol.decode(request, MaintenanceDispatch.Work.class),
                root, root, objects, remaining);
    }

    @Test public void hintedLowerSurvivesLostReplyAndColdCheckpoint() throws Exception {
        var limits = settings(1, 2 << 20, 1);
        var id = UUID.randomUUID();
        int[] index = {0};
        var file = storage().resolve(id + ".sst");
        var w = SortedRun.writeFile(file, () -> index[0] == 20000 ? null :
                new SortedRun.Row(java.util.HexFormat.of().toHexDigits(index[0]++), 5, null), 20000);
        var input = new Layout.Run(id, 0, w.bytes(), 20000, w.bounds().lower(), w.bounds().upper(), 5, 5);
        store.land(shard, new LayoutEvent.Flush(UUID.randomUUID(), UUID.randomUUID(), List.of(), List.of(input), 1));
        var replies = new ArrayList<String>();
        var dispatch = new MaintenanceDispatch((request, time) -> {
            String response = worker(request, time);
            replies.add(Protocol.decode(request, MaintenanceDispatch.Work.class).digest());
            if (replies.size() == 1) throw new IOException("lost worker reply");
            return response;
        }, 2 << 20, 1, 2);
        long before = store.generation(shard);
        store.inject(LayoutEvent.Lower.class, MemoryMetaStore.Fault.UNKNOWN_APPLIED);
        String property = "relive.experimental.directoryHints";
        String old = System.setProperty(property, "true");
        try {
            var report = Maintenance.runOnce(config(limits), Maintenance.Options.all(temporary.getRoot().toPath()),
                    store, objects, dispatch).get(0);
            assertNull(report.failure());
        } finally {
            if (old == null) System.clearProperty(property);
            else System.setProperty(property, old);
        }
        assertEquals(2, replies.size());
        assertEquals(replies.get(0), replies.get(1));
        assertEquals(before + 1, store.generation(shard));
        var ref = Layout.fromLines(layout().lines()).level1().get(0);
        assertTrue(ref.tailBytes() > 65536);
        try (var reader = observer(config(limits))) {
            assertEquals(new Protocol.Entry("00000005", 5, null), reader.readVersion("a", "00000005", 5));
            assertEquals(2L, (long) reader.stats().reads().get("level1_reads"));
            assertNull(reader.readVersion("a", "00000005", 4));
        }
    }

    @Test public void parallelRangesRetryOnlyLostReplyAndPublishOnce() throws Exception {
        var limits = settings(1, 80_000, 1);
        var config = config(limits);
        var expected = write(2, 110, 0, new Random(220), config);
        var first = distributed(limits, this::worker, 1);
        assertNull(first.failure());
        assertTrue(first.level1().runs() > 2);
        var next = write(2, 42, 110, new Random(221), config);
        next.forEach((key, versions) -> expected.computeIfAbsent(key, k -> new TreeMap<>()).putAll(versions));
        var before = store.generation(shard);
        var seen = new java.util.concurrent.ConcurrentHashMap<String, Integer>();
        var together = new java.util.concurrent.CountDownLatch(2);
        var lost = new java.util.concurrent.atomic.AtomicBoolean();
        store.inject(LayoutEvent.Lower.class, MemoryMetaStore.Fault.UNKNOWN_APPLIED);
        var second = distributed(limits, (request, time) -> {
            var work = Protocol.decode(request, MaintenanceDispatch.Work.class);
            if (work.flush()) return worker(request, time);
            seen.merge(work.digest(), 1, Integer::sum);
            together.countDown();
            try { assertTrue(together.await(5, java.util.concurrent.TimeUnit.SECONDS)); }
            catch (InterruptedException e) { throw new IOException(e); }
            String response = worker(request, time);
            if (lost.compareAndSet(false, true)) throw new IOException("response lost after upload");
            return response;
        }, 2);
        assertNull(second.failure());
        assertTrue(seen.size() >= 2);
        assertEquals(seen.size() + 1, seen.values().stream().mapToInt(v -> v).sum());
        assertEquals(1, store.events(shard, before, store.generation(shard)).stream()
                .filter(LayoutEvent.Lower.class::isInstance).count());
        assertEquals(0, second.level0().runs());
        verify(config, expected, 152);
        var live = layout();
        var lease = store.acquire(shard, "gc", 60_000).orElseThrow();
        long now = System.currentTimeMillis();
        var early = MaintenanceGc.collect(storage(), storageId(), store, objects, lease, live, now, 900_000, 5000, () -> {});
        assertEquals(0, early.retired());
        assertTrue(early.protectedAttempts() > 0);
        // Simulate a crash before confirmation of a committed file. Its ticket must not authorize deletion.
        var keep = live.level1().get(0);
        var journal = storage().resolve(".maintenance-a");
        java.nio.file.Files.createFile(journal.resolve("pending.1." + UUID.randomUUID() + ".1." + keep.id()));
        var unknown = java.nio.file.Files.createFile(storage().resolve(UUID.randomUUID() + ".sst"));
        long late = now + 4_000_000;
        var gc = MaintenanceGc.collect(storage(), storageId(), store, objects, lease, live, late, 900_000, 5000, () -> {});
        assertTrue(gc.retired() > 0);
        assertTrue(gc.abandoned() > 0);
        assertTrue(java.nio.file.Files.exists(unknown));
        assertEquals(live.level1().size(), objects.objects.size());
        assertEquals(new MaintenanceGc.Counts(0, 0, 0),
                MaintenanceGc.collect(storage(), storageId(), store, objects, lease, live, late, 900_000, 5000, () -> {}));
        store.release(lease);
        verify(config, expected, 152);
    }

    @Test public void failedOrMisroutedWorkerCannotRetireAnyInput() throws Exception {
        var limits = settings(1, 80_000, 1);
        var expected = write(1, 105, 0, new Random(823), config(limits));
        round(settings(1, 80_000, 100));
        var before = layout();
        assertTrue(before.level0().size() > 1);
        var history = store.retirements(shard);
        var failed = distributed(limits, (request, time) -> {
            if (Protocol.decode(request, MaintenanceDispatch.Work.class).lower() != null)
                throw new IOException("injected worker failure");
            return worker(request, time);
        }, 1);
        assertTrue(failed.failure(), failed.failure().contains("injected worker failure"));
        assertEquals(before, layout());
        assertEquals(history, store.retirements(shard));
        var corrupt = distributed(limits, (request, time) -> {
            var response = Protocol.decode(worker(request, time), MaintenanceDispatch.Result.class);
            return Protocol.JSON.toJson(new MaintenanceDispatch.Result("wrong", response.outputs(), response.phases()));
        }, 1);
        assertTrue(corrupt.failure(), corrupt.failure().contains("Mismatched"));
        assertEquals(before, layout());
        assertNull(distributed(limits, this::worker, 1).failure());
        verify(config(limits), expected, 105);
    }

    @Test public void invocationTimeoutCapsEachAttemptIndependentlyOfRoundDeadline() throws Exception {
        var limits = settings(1, 80_000, 1);
        var expected = write(1, 60, 0, new Random(901), config(limits));
        var budgets = new ArrayList<Long>();
        var dropped = new java.util.concurrent.atomic.AtomicBoolean();
        var dispatch = new MaintenanceDispatch((request, time) -> {
            budgets.add(time);
            if (dropped.compareAndSet(false, true)) throw new IOException("simulated dropped Lambda response");
            return worker(request, time);
        }, 1 << 20, 2, 2, 5_000L);
        var report = Maintenance.runOnce(config(limits), Maintenance.Options.all(temporary.getRoot().toPath()),
                store, objects, dispatch).get(0);
        assertNull(report.failure());
        assertTrue(budgets.size() >= 2);
        for (long budget : budgets) assertTrue("Attempt budget must be capped at 5000 ms, was " + budget, budget > 0 && budget <= 5_000L);
        verify(config(limits), expected, 60);
    }

    @Test public void expiredRemoteOwnerCannotCommitEvenAfterAllOutputsAreReady() throws Exception {
        var limits = settings(1, 80_000, 1);
        write(1, 20, 0, new Random(240), config(limits));
        var before = layout();
        var failed = distributed(limits, (request, time) -> {
            String response = worker(request, time);
            store.advance(1_000_000);
            assertTrue(store.acquire(shard, "new-maintainer", 60_000).isPresent());
            return response;
        }, 1);
        assertTrue(failed.failure(), failed.failure().contains("lease"));
        assertEquals(before, layout());
        assertTrue(store.retirements(shard).isEmpty());
    }

    @Test public void softDeadlineStopsBetweenTasksCleanlyAndWritesCheckpoint() throws Exception {
        var flushSettings = new ReliveClientConfig.Maintenance(1, 1L << 40, 1L << 40, 64 * 1024, 4, 1L << 20,
                100, 1L << 40, 1L << 30, 1 << 16, 1_000_000, 60_000, 60_000, 0);
        var config = config(flushSettings);
        var expected = write(2, 60, 0, new Random(701), config);
        assertNull(Maintenance.runOnce(config,
                new Maintenance.Options(List.of(), temporary.getRoot().toPath(), true, false, false),
                store, objects).get(0).failure());
        var level0 = layout().level0();
        assertTrue("need at least 2 L0 runs to test stopping between lowers: " + level0.size(), level0.size() >= 2);
        long oneRunBytes = level0.get(0).bytes();
        // Each lower takes ~1100 ms; with maxRuntimeMillis=2000, lower #1 completes (~900 ms remaining < 200 ms reserve + 1100 ms)
        // so the round stops cleanly before starting doomed lower #2 and still writes the checkpoint.
        var slowObjects = new MemoryObjectStore() {
            @Override public void put(String key, Path file) throws IOException {
                try { Thread.sleep(1_100); } catch (InterruptedException e) { Thread.currentThread().interrupt(); throw new IOException(e); }
                super.put(key, file);
            }
        };
        objects = slowObjects;
        var tight = new ReliveClientConfig.Maintenance(1, 1L << 40, 1L << 40, 1L << 30, 4, 1L << 20,
                1, 1L << 40, oneRunBytes, 1 << 16, 1, 2_000, 60_000, 0, oneRunBytes);
        var report = Maintenance.runOnce(config(tight), Maintenance.Options.all(temporary.getRoot().toPath()),
                store, objects).get(0);
        assertNull("round must stop cleanly without deadline abort: " + report, report.failure());
        assertEquals("only first lower should run before soft-deadline stop", 1, report.tasks().size());
        assertEquals("lower", report.tasks().get(0).kind());
        assertTrue("remaining L0 runs stay intact for next round", layout().level0().size() >= 1);
        assertEquals("checkpoint must be written on soft-deadline exit",
                layout().generation(), store.head(shard).checkpoint());
        verify(config(tight), expected, 60);
    }

    @Test public void midTaskFailureAfterPriorTaskStillCheckpointsCompletedWork() throws Exception {
        var config = config(settings(1, 1 << 16, 1));
        var expected = write(1, 20, 0, new Random(702), config);
        objects.failPuts.set(1);
        var tightCheckpoint = new ReliveClientConfig.Maintenance(1, 1L << 40, 1L << 40, 1L << 30, 4, 1L << 20,
                1, 1L << 40, 1L << 30, 1 << 16, 1, 60_000, 60_000, 0);
        var report = Maintenance.runOnce(config(tightCheckpoint), Maintenance.Options.all(temporary.getRoot().toPath()),
                store, objects).get(0);
        assertNotNull("lower upload failure must still be reported", report.failure());
        assertEquals("flush task completed before lower failed", 1, report.tasks().size());
        assertEquals("flush", report.tasks().get(0).kind());
        assertEquals("completed flush work must still be checkpointed",
                layout().generation(), store.head(shard).checkpoint());
        verify(config(tightCheckpoint), expected, 20);
    }

    @Test public void pipelinedLowerUploadsConcurrentlyPreservesOrderAndCleansTempFiles() throws Exception {
        var inFlight = new java.util.concurrent.atomic.AtomicInteger();
        var peak = new java.util.concurrent.atomic.AtomicInteger();
        var overlap = new java.util.concurrent.CountDownLatch(2);
        var asyncObjects = new MemoryObjectStore() {
            @Override public boolean supportsAsyncPut() { return true; }
            @Override public void put(String key, Path file) throws IOException {
                int current = inFlight.incrementAndGet();
                peak.accumulateAndGet(current, Math::max);
                overlap.countDown();
                try {
                    overlap.await(2, java.util.concurrent.TimeUnit.SECONDS);
                    super.put(key, file);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException(e);
                } finally {
                    inFlight.decrementAndGet();
                }
            }
        };
        objects = asyncObjects;
        var tempDir = temporary.newFolder("lower-async-ok").toPath();
        var settings = settings(1, 1 << 16, 1, 4);
        var config = config(settings);
        var expected = write(2, 160, 0, new Random(703), config);
        var report = Maintenance.runOnce(config, Maintenance.Options.all(tempDir), store, objects).get(0);
        assertNull(report.toString(), report.failure());
        var lowerTask = report.tasks().stream().filter(t -> "lower".equals(t.kind())).findFirst().orElseThrow();
        assertTrue("expected >= 4 L1 outputs, got " + lowerTask.outputs(), lowerTask.outputs() >= 4);
        assertTrue("expected concurrent uploads >= 2, peak=" + peak.get(), peak.get() >= 2);
        assertTrue("pipelined lower should report upload_wait phase", lowerTask.phases().containsKey("upload_wait"));
        assertTrue(layout().level0().isEmpty());
        var l1 = layout().level1();
        for (int i = 1; i < l1.size(); i++)
            assertTrue("L1 outputs must remain strictly sorted and disjoint", l1.get(i - 1).upper().compareTo(l1.get(i).lower()) < 0);
        try (var leftover = java.nio.file.Files.list(tempDir)) {
            assertEquals("no temporary files may remain", List.of(), leftover.toList());
        }
        verify(config, expected, 160);
    }

    @Test public void pipelinedLowerUploadFailurePropagatesAndCleansAllTempFiles() throws Exception {
        var calls = new java.util.concurrent.atomic.AtomicInteger();
        var asyncObjects = new MemoryObjectStore() {
            @Override public boolean supportsAsyncPut() { return true; }
            @Override public void put(String key, Path file) throws IOException {
                int n = calls.incrementAndGet();
                if (n == 2) throw new IOException("injected async upload failure");
                try { Thread.sleep(30); } catch (InterruptedException e) { Thread.currentThread().interrupt(); throw new IOException(e); }
                super.put(key, file);
            }
        };
        objects = asyncObjects;
        var tempDir = temporary.newFolder("lower-async-fail").toPath();
        var settings = settings(1, 1 << 16, 1, 4);
        var config = config(settings);
        var expected = write(2, 160, 0, new Random(704), config);
        assertNull(Maintenance.runOnce(config, new Maintenance.Options(List.of(), tempDir, true, false, false),
                store, objects).get(0).failure());
        long before = store.generation(shard);
        var failed = Maintenance.runOnce(config, Maintenance.Options.all(tempDir), store, objects).get(0);
        assertTrue(String.valueOf(failed.failure()), failed.failure() != null
                && failed.failure().contains("injected async upload failure"));
        assertEquals("failed pipelined lower must publish nothing", before, store.generation(shard));
        try (var leftover = java.nio.file.Files.list(tempDir)) {
            assertEquals("no temporary files may remain after failure", List.of(), leftover.toList());
        }
        verify(config, expected, 160);
    }

    @Test public void leaseLostAfterCompletedFlushDoesNotWriteCheckpoint() throws Exception {
        var config = config(settings(1, 1 << 16, 1));
        var checkpointCalls = new java.util.concurrent.atomic.AtomicInteger();
        store = new MemoryMetaStore() {
            @Override public synchronized void writeCheckpoint(MetaStore.Shard target, Layout layout) {
                checkpointCalls.incrementAndGet();
                super.writeCheckpoint(target, layout);
            }
        };
        ReliveClient.initialize(config, store);
        var expected = write(1, 20, 0, new Random(705), config);
        store.beforeAppend = (target, event) -> {
            if (!(event instanceof LayoutEvent.Lower)) return;
            store.beforeAppend = null;
            store.advance(1_000_000);
            assertTrue(store.acquire(target, "thief", 60_000).isPresent());
        };
        var tightCheckpoint = new ReliveClientConfig.Maintenance(1, 1L << 40, 1L << 40, 1L << 30, 4, 1L << 20,
                1, 1L << 40, 1L << 30, 1 << 16, 1, 60_000, 60_000, 0);
        var report = Maintenance.runOnce(config(tightCheckpoint), Maintenance.Options.all(temporary.getRoot().toPath()),
                store, objects).get(0);
        assertTrue(String.valueOf(report.failure()), report.failure() != null && report.failure().contains("lease"));
        assertEquals("flush succeeded before lower lost lease", 1, report.tasks().size());
        assertEquals("superseded maintainer must never write checkpoint", 0, checkpointCalls.get());
        assertEquals(0L, store.head(shard).checkpoint());
        verify(config(tightCheckpoint), expected, 20);
    }

    @Test public void checkpointFailureIsNotRetriedByCatchFallback() throws Exception {
        var checkpointCalls = new java.util.concurrent.atomic.AtomicInteger();
        store = new MemoryMetaStore() {
            @Override public synchronized void writeCheckpoint(MetaStore.Shard target, Layout layout) {
                checkpointCalls.incrementAndGet();
                throw new IllegalStateException("checkpoint throttled");
            }
        };
        var tightCheckpoint = new ReliveClientConfig.Maintenance(1, 1L << 40, 1L << 40, 1L << 30, 4, 1L << 20,
                100, 1L << 40, 1L << 30, 1 << 16, 1, 60_000, 60_000, 0);
        var config = config(tightCheckpoint);
        ReliveClient.initialize(config, store);
        write(1, 10, 0, new Random(706), config);
        var report = Maintenance.runOnce(config, Maintenance.Options.all(temporary.getRoot().toPath()),
                store, objects).get(0);
        assertTrue(String.valueOf(report.failure()), report.failure() != null && report.failure().contains("checkpoint throttled"));
        assertEquals("failed checkpoint must not be invoked twice", 1, checkpointCalls.get());
    }

    @Test public void pipelinedLowerFallsBackToSingleDiskSlotAtLargeSstBytes() {
        assertEquals(3, MaintenanceWorker.pipelinedDiskSlots(settings(1, 64L << 20, 1, 4)));
        assertEquals(1, MaintenanceWorker.pipelinedDiskSlots(settings(1, 128L << 20, 1, 4)));
        assertEquals(1, MaintenanceWorker.pipelinedDiskSlots(settings(1, 256L << 20, 1, 4)));
        assertEquals(1, MaintenanceWorker.pipelinedDiskSlots(settings(1, 64L << 20, 1, 1)));
        assertEquals(4, MaintenanceWorker.pipelinedDiskSlots(settings(1, 1L << 16, 1, 4)));
    }

    @Test public void pipelinedLowerDeadlineExpiryCleansAllTempFiles() throws Exception {
        var asyncObjects = new MemoryObjectStore() {
            @Override public boolean supportsAsyncPut() { return true; }
            @Override public void put(String key, Path file) throws IOException {
                try { Thread.sleep(5_000); } catch (InterruptedException e) { Thread.currentThread().interrupt(); throw new IOException(e); }
                super.put(key, file);
            }
        };
        objects = asyncObjects;
        var tempDir = temporary.newFolder("lower-async-timeout").toPath();
        var config = config(settings(1, 1 << 16, 1, 4));
        write(2, 120, 0, new Random(707), config);
        assertNull(Maintenance.runOnce(config, new Maintenance.Options(List.of(), tempDir, true, false, false),
                store, objects).get(0).failure());
        var tight = new ReliveClientConfig.Maintenance(1, 1L << 40, 1L << 40, 1L << 30, 4, 1L << 20,
                1, 1L << 40, 1L << 30, 1 << 16, 1_000_000, 1_000, 60_000, 0);
        var failed = Maintenance.runOnce(config(tight), Maintenance.Options.all(tempDir), store, objects).get(0);
        assertTrue(String.valueOf(failed.failure()), failed.failure() != null && failed.failure().contains("deadline"));
        try (var leftover = java.nio.file.Files.list(tempDir)) {
            assertEquals("no temporary files may remain after deadline expiry", List.of(), leftover.toList());
        }
    }

    @Test public void pipelinedLowerWorksThroughMaintenanceDispatchWorker() throws Exception {
        var asyncObjects = new MemoryObjectStore() {
            @Override public boolean supportsAsyncPut() { return true; }
        };
        objects = asyncObjects;
        var limits = settings(1, 1 << 16, 1, 4);
        var config = config(limits);
        var expected = write(2, 120, 0, new Random(708), config);
        var report = distributed(limits, this::worker, 1);
        assertNull(report.toString(), report.failure());
        var lower = report.tasks().stream().filter(t -> "lower".equals(t.kind())).findFirst().orElseThrow();
        assertTrue(lower.outputs() >= 2);
        assertTrue(lower.phases().containsKey("upload_wait"));
        assertTrue(layout().level0().isEmpty());
        verify(config, expected, 120);
    }

    @Test public void localParallelLowerSplitsRangesPreservesSnapshotsAndBoundsTempFiles() throws Exception {
        var tempDir = temporary.newFolder("lower-parallel-ok").toPath();
        var peakTemp = new java.util.concurrent.atomic.AtomicInteger();
        var asyncObjects = new MemoryObjectStore() {
            @Override public boolean supportsAsyncPut() { return true; }
            @Override public void put(String key, Path file) throws IOException {
                try (var list = java.nio.file.Files.list(tempDir)) {
                    peakTemp.accumulateAndGet((int) list.count(), Math::max);
                }
                try { Thread.sleep(15); } catch (InterruptedException e) { Thread.currentThread().interrupt(); throw new IOException(e); }
                super.put(key, file);
            }
        };
        objects = asyncObjects;
        var limits = settings(1, 1 << 16, 1, 4);
        var config = config(limits);
        var random = new Random(801);
        var expected = write(2, 180, 0, random, config);
        assertNull(Maintenance.runOnce(config, Maintenance.Options.all(tempDir), store, objects).get(0).failure());
        assertTrue("need >= 4 L1 runs to split ranges, got " + layout().level1().size(), layout().level1().size() >= 4);
        write(2, 120, 180, random, config).forEach((k, v) ->
                expected.computeIfAbsent(k, ignored -> new TreeMap<>()).putAll(v));

        MaintenanceDispatch.localMinRangeBytesOverride = 32 * 1024L;
        try {
            var report = Maintenance.runOnce(config, Maintenance.Options.all(tempDir), store, objects).get(0);
            assertNull(report.toString(), report.failure());
            var lower = report.tasks().stream().filter(t -> "lower".equals(t.kind())).findFirst().orElseThrow();
            assertTrue("expected worker_tasks >= 2, phases=" + lower.phases(),
                    lower.phases().getOrDefault("worker_tasks", 0L) >= 2L);
            assertTrue("expected local_concurrency >= 2, phases=" + lower.phases(),
                    lower.phases().getOrDefault("local_concurrency", 0L) >= 2L);
            assertTrue("peak temp files must stay bounded (<= 16), was " + peakTemp.get(), peakTemp.get() <= 16);
        } finally {
            MaintenanceDispatch.localMinRangeBytesOverride = 0L;
        }
        assertTrue(layout().level0().isEmpty());
        var l1 = layout().level1();
        for (int i = 1; i < l1.size(); i++)
            assertTrue("L1 outputs must remain strictly disjoint and sorted", l1.get(i - 1).upper().compareTo(l1.get(i).lower()) < 0);
        try (var leftover = java.nio.file.Files.list(tempDir)) {
            assertEquals("no temporary files may remain", List.of(), leftover.toList());
        }
        verify(config, expected, 300);
    }

    @Test public void localParallelLowerCancelsSiblingsAndCleansTempFilesOnFailureAndLeaseLoss() throws Exception {
        var tempDir = temporary.newFolder("lower-parallel-fail").toPath();
        var failAfter = new java.util.concurrent.atomic.AtomicInteger(0);
        var asyncObjects = new MemoryObjectStore() {
            @Override public boolean supportsAsyncPut() { return true; }
            @Override public void put(String key, Path file) throws IOException {
                if (failAfter.get() > 0 && failAfter.decrementAndGet() == 0)
                    throw new IOException("injected parallel range failure");
                try { Thread.sleep(15); } catch (InterruptedException e) { Thread.currentThread().interrupt(); throw new IOException(e); }
                super.put(key, file);
            }
        };
        objects = asyncObjects;
        var limits = settings(1, 1 << 16, 1, 4);
        var config = config(limits);
        var random = new Random(802);
        var expected = write(2, 160, 0, random, config);
        assertNull(Maintenance.runOnce(config, Maintenance.Options.all(tempDir), store, objects).get(0).failure());
        write(2, 80, 160, random, config).forEach((k, v) ->
                expected.computeIfAbsent(k, ignored -> new TreeMap<>()).putAll(v));
        assertNull(Maintenance.runOnce(config, new Maintenance.Options(List.of(), tempDir, true, false, false),
                store, objects).get(0).failure());
        var before = layout();
        var retirementsBefore = store.retirements(shard);

        MaintenanceDispatch.localMinRangeBytesOverride = 32 * 1024L;
        try {
            failAfter.set(2);
            var failed = Maintenance.runOnce(config, Maintenance.Options.all(tempDir), store, objects).get(0);
            assertTrue(String.valueOf(failed.failure()), failed.failure() != null
                    && failed.failure().contains("injected parallel range failure"));
            assertEquals(before, layout());
            assertEquals(retirementsBefore, store.retirements(shard));
            try (var leftover = java.nio.file.Files.list(tempDir)) {
                assertEquals("no temporary files may remain after failure", List.of(), leftover.toList());
            }

            // Lease loss mid-lower must also abort without publishing or retiring anything.
            failAfter.set(0);
            store.beforeAppend = (target, event) -> {
                if (!(event instanceof LayoutEvent.Lower)) return;
                store.beforeAppend = null;
                store.advance(1_000_000);
                assertTrue(store.acquire(target, "rival", 60_000).isPresent());
            };
            var lost = Maintenance.runOnce(config, Maintenance.Options.all(tempDir), store, objects).get(0);
            assertTrue(String.valueOf(lost.failure()), lost.failure() != null && lost.failure().contains("lease"));
            assertEquals(before, layout());
            assertEquals(retirementsBefore, store.retirements(shard));
            try (var leftover = java.nio.file.Files.list(tempDir)) {
                assertEquals("no temporary files may remain after lease loss", List.of(), leftover.toList());
            }
        } finally {
            MaintenanceDispatch.localMinRangeBytesOverride = 0L;
        }
        verify(config, expected, 240);
    }

    @Test public void untouchedL1ZeroCopyPassThroughSkipsInternalGapsAndPreservesGcAndSnapshots() throws Exception {
        var openedKeys = java.util.Collections.synchronizedSet(new java.util.HashSet<String>());
        var spyObjects = new MemoryObjectStore() {
            @Override public boolean supportsAsyncPut() { return true; }
            @Override public SortedRun.Input open(String key, long bytes) throws IOException {
                openedKeys.add(key);
                return super.open(key, bytes);
            }
        };
        objects = spyObjects;
        // 64 KiB sstBytes -> minSkipBytes = 128 KiB. Create >= 8 disjoint L1 SSTs across keys 00000000..09ffffff.
        var limits = settings(1, 1 << 16, 1, 4);
        var config = config(limits);
        var expected = new TreeMap<String, TreeMap<Long, String>>();
        String payload = "aa".repeat(2500);
        try (var writer = new SealedFixtureWriter(storage(), store, shard, config.segmentBytes())) {
            for (int band = 0; band < 10; band++) {
                var batch = new ArrayList<Protocol.Mutation>();
                for (int j = 0; j < 30; j++) {
                    String key = String.format("%02x%06x", band * 16 + 1, j);
                    batch.add(new Protocol.Mutation(key, 1L, payload));
                    expected.computeIfAbsent(key, ignored -> new TreeMap<>()).put(1L, payload);
                }
                writer.write(batch);
            }
        }
        var tempDir = temporary.newFolder("lower-skip-ok").toPath();
        assertNull(Maintenance.runOnce(config, Maintenance.Options.all(tempDir), store, objects).get(0).failure());
        var initialL1 = new ArrayList<>(layout().level1());
        initialL1.sort(java.util.Comparator.comparing(Layout.Run::lower));
        assertTrue("need >= 8 initial L1 runs, got " + initialL1.size(), initialL1.size() >= 8);
        String firstKey = initialL1.get(0).lower();
        String lastKey = initialL1.get(initialL1.size() - 1).upper();

        // Write ONE wide L0 SST touching ONLY the very first and very last L1 runs (with a tombstone too).
        try (var writer = new SealedFixtureWriter(storage(), store, shard, config.segmentBytes())) {
            writer.write(List.of(
                    new Protocol.Mutation(firstKey, 2L, "bb".repeat(32)),
                    new Protocol.Mutation(lastKey, 2L, null)));
            expected.computeIfAbsent(firstKey, ignored -> new TreeMap<>()).put(2L, "bb".repeat(32));
            expected.computeIfAbsent(lastKey, ignored -> new TreeMap<>()).put(2L, null);
        }
        assertNull(Maintenance.runOnce(config, new Maintenance.Options(List.of(), tempDir, true, false, false),
                store, objects).get(0).failure());
        assertEquals(1, layout().level0().size());

        openedKeys.clear();
        var report = Maintenance.runOnce(config, Maintenance.Options.all(tempDir), store, objects).get(0);
        assertNull(report.toString(), report.failure());
        var lowerTask = report.tasks().stream().filter(t -> "lower".equals(t.kind())).findFirst().orElseThrow();
        long skipped = lowerTask.phases().getOrDefault("skipped_l1_files", 0L);
        assertTrue("expected >= 4 untouched interior L1 files skipped, phases=" + lowerTask.phases(), skipped >= 4);

        var afterL1Ids = layout().level1().stream().map(Layout.Run::id).collect(java.util.stream.Collectors.toSet());
        var retiredFiles = store.retirements(shard).stream().flatMap(r -> r.files().stream())
                .collect(java.util.stream.Collectors.toSet());
        int preservedUntouched = 0;
        for (int i = 1; i < initialL1.size() - 1; i++) {
            var run = initialL1.get(i);
            if (afterL1Ids.contains(run.id())) {
                preservedUntouched++;
                assertFalse("skipped L1 must never be opened from ObjectStore: " + run.id(),
                        openedKeys.contains(ReliveClient.objectName(storageId(), run.id())));
                assertFalse("skipped L1 must never be marked retired: " + run.id(),
                        retiredFiles.contains("l1:" + run.id()));
            }
        }
        assertEquals(skipped, preservedUntouched);

        // Verify GC plan & collect report zero "referenced file" conflicts on skipped L1 files.
        var planReport = Maintenance.runOnce(config,
                new Maintenance.Options(List.of("a"), tempDir, false, false, false, true, false),
                store, objects).get(0);
        assertNull("GC plan must succeed cleanly after skipped-L1 lower: " + planReport, planReport.failure());
        assertEquals("no retired file may still be referenced by layout", 0, planReport.collection().referenced());
        var gc = Maintenance.runOnce(config,
                new Maintenance.Options(List.of("a"), tempDir, false, false, false, false, true),
                store, objects).get(0);
        assertNull("GC collect must succeed cleanly after skipped-L1 lower: " + gc, gc.failure());
        verify(config, expected, 2);
    }

    @Test public void untouchedL1PassThroughRejectsConcurrentEnvelopeMutationAndAbsorbsTinyIslands() throws Exception {
        var limits = settings(1, 1 << 16, 1, 4);
        var config = config(limits);
        String payload = "cc".repeat(2500);
        try (var writer = new SealedFixtureWriter(storage(), store, shard, config.segmentBytes())) {
            for (int band = 1; band <= 8; band++) {
                var batch = new ArrayList<Protocol.Mutation>();
                for (int j = 0; j < 30; j++)
                    batch.add(new Protocol.Mutation(String.format("%02x%06x", band * 16, j), 1L, payload));
                writer.write(batch);
            }
        }
        var tempDir = temporary.newFolder("lower-skip-guard").toPath();
        assertNull(Maintenance.runOnce(config, Maintenance.Options.all(tempDir), store, objects).get(0).failure());
        var initialL1 = new ArrayList<>(layout().level1());
        initialL1.sort(java.util.Comparator.comparing(Layout.Run::lower));
        assertTrue("need >= 6 initial L1 runs, got " + initialL1.size(), initialL1.size() >= 6);

        // Write a tiny 1-key L0 strictly BEFORE initialL1[0] and strictly AFTER initialL1[last]:
        // anti-fragmentation must absorb initialL1[0] and initialL1[last] instead of creating tiny orphan L1 SSTs.
        String tinyBefore = "00000001";
        String tinyAfter = "ff000001";
        try (var writer = new SealedFixtureWriter(storage(), store, shard, config.segmentBytes())) {
            writer.write(List.of(
                    new Protocol.Mutation(tinyBefore, 2L, "11"),
                    new Protocol.Mutation(tinyAfter, 2L, "22")));
        }
        assertNull(Maintenance.runOnce(config, new Maintenance.Options(List.of(), tempDir, true, false, false),
                store, objects).get(0).failure());

        var raw = Maintenance.select(layout().level0(), layout().level1(), limits.lowerBatchBytes(), limits.lowerMaxInputBytes());
        var planned = Maintenance.planLower(config.cfsRoot().resolve(storageId().toString()), raw, limits.sstBytes());
        assertTrue("interior L1 runs should still be skipped", planned.skippedFiles() >= 2);
        var replacedIds = planned.level1().stream().map(Layout.Run::id).collect(java.util.stream.Collectors.toSet());
        assertTrue("boundary L1[0] must be absorbed to avoid tiny leading island", replacedIds.contains(initialL1.get(0).id()));
        assertTrue("boundary L1[last] must be absorbed to avoid tiny trailing island",
                replacedIds.contains(initialL1.get(initialL1.size() - 1).id()));

        // Inject a concurrent L1 replacement inside the skipped gap before publish: predicate must reject it!
        var skippedRun = initialL1.stream().filter(r -> !replacedIds.contains(r.id())).findFirst().orElseThrow();
        var beforeLayout = layout();
        store.beforeAppend = (target, event) -> {
            if (!(event instanceof LayoutEvent.Lower)) return;
            store.beforeAppend = null;
            var replacement = new Layout.Run(UUID.randomUUID(), 1, skippedRun.bytes(), skippedRun.rows(),
                    skippedRun.lower(), skippedRun.upper(), skippedRun.minTs(), skippedRun.maxTs());
            var synthetic = new LayoutEvent.Lower(UUID.randomUUID(), UUID.randomUUID(), List.of(),
                    List.of(skippedRun.id()), List.of(replacement), System.currentTimeMillis());
            try {
                var curHead = store.head(target);
                store.append(target, curHead.generation(), synthetic, null);
            } catch (IOException e) {
                throw new java.io.UncheckedIOException(e);
            }
        };
        var rejected = Maintenance.runOnce(config, Maintenance.Options.all(tempDir), store, objects).get(0);
        assertTrue(String.valueOf(rejected.failure()), rejected.failure() != null
                && rejected.failure().contains("Compaction inputs changed"));
        assertEquals(beforeLayout.level0(), layout().level0());
    }

    @Test public void selectSplitsFifoBatchBeforeGapOrL1ExplosionButStillCoalescesContainedRuns() {
        var l1 = new ArrayList<Layout.Run>();
        for (int i = 0; i < 10; i++) {
            String lo = String.format("%02x00", i * 16);
            String hi = String.format("%02x99", i * 16);
            l1.add(new Layout.Run(UUID.randomUUID(), 1, 1000, 10, lo, hi, 1, 1));
        }
        // Case A: [L0_t0, L0_t9] spans 8 gap L1s (8000 bytes > maxGap 2000) -> splits to [L0_t0].
        var l0a = new Layout.Run(UUID.randomUUID(), 0, 100, 1, "0000", "0050", 2, 2);
        var l0b = new Layout.Run(UUID.randomUUID(), 0, 100, 1, "9000", "9050", 2, 2);
        var splitGap = Maintenance.select(List.of(l0a, l0b), l1, 500, 500, 2000, 100_000);
        assertEquals(List.of(l0a), splitGap.level0());
        assertEquals(1, splitGap.level1().size());

        // Case B: [L0_narrow, L0_wide] exceeds maxTotalBytes (4000) -> splits before L0_wide.
        var l0Wide = new Layout.Run(UUID.randomUUID(), 0, 100, 1, "0000", "9099", 2, 2);
        var splitTotal = Maintenance.select(List.of(l0a, l0Wide), l1, 500, 500, 100_000, 4000);
        assertEquals(List.of(l0a), splitTotal.level0());

        // Case C: [L0_wide, L0_contained] adds 0 extra L1 bytes -> MUST stay coalesced in one batch!
        var coalesced = Maintenance.select(List.of(l0Wide, l0a), l1, 500, 500, 2000, 4000);
        assertEquals(List.of(l0Wide, l0a), coalesced.level0());
    }

    @Test public void sizeAwareSoftDeadlineSkipsOversizedNextLowerWhileAllowingColdStart() throws Exception {
        var config = config(settings(1, 1 << 16, 1, 4));
        // Seed >= 6 L1 runs in key bands 10..60.
        String payload = "dd".repeat(2500);
        try (var writer = new SealedFixtureWriter(storage(), store, shard, config.segmentBytes())) {
            for (int band = 1; band <= 6; band++) {
                var batch = new ArrayList<Protocol.Mutation>();
                for (int j = 0; j < 30; j++)
                    batch.add(new Protocol.Mutation(String.format("%02x%06x", band * 16, j), 1L, payload));
                writer.write(batch);
            }
        }
        var tempDir = temporary.newFolder("lower-size-deadline").toPath();
        assertNull(Maintenance.runOnce(config, Maintenance.Options.all(tempDir), store, objects).get(0).failure());
        assertTrue("need >= 6 L1 runs, got " + layout().level1().size(), layout().level1().size() >= 6);

        // Flush L0 #1 (tiny, outside L1 in band 00 -> 0 L1 overlap) then L0 #2 (touches ALL 6 L1 bands!).
        try (var writer = new SealedFixtureWriter(storage(), store, shard, config.segmentBytes())) {
            writer.write(List.of(new Protocol.Mutation("00000001", 2L, "11")));
        }
        assertNull(Maintenance.runOnce(config, new Maintenance.Options(List.of(), tempDir, true, false, false),
                store, objects).get(0).failure());
        long smallL0Bytes = layout().level0().get(0).bytes();
        try (var writer = new SealedFixtureWriter(storage(), store, shard, config.segmentBytes())) {
            var wide = new ArrayList<Protocol.Mutation>();
            for (int band = 1; band <= 6; band++) wide.add(new Protocol.Mutation(String.format("%02x000000", band * 16), 2L, "22"));
            writer.write(wide);
        }
        assertNull(Maintenance.runOnce(config, new Maintenance.Options(List.of(), tempDir, true, false, false),
                store, objects).get(0).failure());
        assertEquals(2, layout().level0().size());

        // Each put sleeps 200 ms. Small L0 #1 (1 output, ~300ms) runs fast; next L0 #2 is ~10x larger (~3000ms).
        // With maxRuntime=1200ms, size-aware estimator predicts L0 #2 will exceed remaining ~900ms and stops cleanly!
        objects = new MemoryObjectStore() {
            { objects.putAll(MaintenanceTest.this.objects.objects); }
            @Override public void put(String key, Path file) throws IOException {
                try { Thread.sleep(250); } catch (InterruptedException e) { Thread.currentThread().interrupt(); throw new IOException(e); }
                super.put(key, file);
            }
        };
        var tight = new ReliveClientConfig.Maintenance(1, 1L << 40, 1L << 40, 1L << 30, 1, 1L << 20,
                1, 1L << 40, smallL0Bytes, 1 << 16, 1, 1_200, 60_000, 0, smallL0Bytes);
        var report = Maintenance.runOnce(config(tight), Maintenance.Options.all(tempDir), store, objects).get(0);
        assertNull("size-aware soft deadline must stop before oversized L0 #2: " + report, report.failure());
        assertEquals("only L0 #1 should complete in tight round", 1, report.tasks().size());
        assertEquals(1, layout().level0().size());
        assertEquals(layout().generation(), store.head(shard).checkpoint());

        // Cold-start anti-livelock: in the next fresh round (lowersCompleted == 0), oversized L0 #2 MUST be attempted
        // and complete cleanly when given enough budget!
        var nextRound = new ReliveClientConfig.Maintenance(1, 1L << 40, 1L << 40, 1L << 30, 1, 1L << 20,
                1, 1L << 40, 1L << 30, 1 << 16, 1, 15_000, 60_000, 0, 1L << 30);
        var report2 = Maintenance.runOnce(config(nextRound), Maintenance.Options.all(tempDir), store, objects).get(0);
        assertNull(report2.toString(), report2.failure());
        assertTrue(layout().level0().isEmpty());
    }
}
