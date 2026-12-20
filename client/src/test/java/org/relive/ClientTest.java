package org.relive;

import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.*;

/** Client behavior over in-process metadata and a local directory; the mounted protocol is checked by the integration tests. */
public class ClientTest {
    @Rule public TemporaryFolder temporary = new TemporaryFolder();
    private MemoryMetaStore store;
    private MetaStore.Shard shard;
    private ReliveClientConfig config;

    @Before public void initialize() throws IOException {
        store = new MemoryMetaStore();
        config = config(1 << 20);
        ReliveClient.initialize(config, store);
        shard = new MetaStore.Shard("demo", "a");
    }

    private ReliveClientConfig config(long segmentBytes) { return config(segmentBytes, 30_000); }

    private ReliveClientConfig config(long segmentBytes, int prepareTimeoutMillis) {
        var database = new ReliveClientConfig.Database("dynamodb", "unused", "ns", URI.create("http://127.0.0.1:1"), "us-east-1", null, null, null, 2000, 2);
        return new ReliveClientConfig(temporary.getRoot().toPath(), "demo", List.of("a", "b"), database, 12, 500,
                SegmentFormat.MAX_PAYLOAD_BYTES, segmentBytes, ReliveClientConfig.DEFAULT_SEGMENT_ROWS, prepareTimeoutMillis, 64 << 20, 256 * 1024, null,
                ReliveClientConfig.Maintenance.DEFAULTS);
    }

    private Path storage() throws IOException {
        return temporary.getRoot().toPath().resolve(store.catalog("demo").orElseThrow().storageId().toString());
    }

    private long count(Layout.State state) throws IOException {
        return layout().segments().stream().filter(segment -> segment.state() == state).count();
    }

    /** Writes rows of about 2 KB until the client has rotated {@code rotations} times; returns the keys written. */
    private static List<String> writeUntilRotated(ReliveClient client, int first, long rotations) throws IOException {
        var keys = new ArrayList<String>();
        for (int i = first; client.stats().rotations() < rotations; i++) {
            if (i - first > 10_000) throw new AssertionError("no rotation");
            client.write("a", write(key(i), 3, "ab".repeat(1000)));
            keys.add(key(i));
        }
        return keys;
    }

    private ReliveClient client() throws IOException { return ReliveClient.openExisting(config, store); }

    private static Protocol.Write write(String key, long ts, String value) {
        return new Protocol.Write(List.of(new Protocol.Mutation(key, ts, value)));
    }

    private static List<Protocol.Entry> read(ReliveClient client, long ts, Protocol.Scan... scans) throws IOException {
        var list = scans.length == 0 ? List.of(new Protocol.Scan(null, false, null, false, false, 0)) : List.of(scans);
        var found = new ArrayList<Protocol.Entry>();
        client.stream("a", new Protocol.Read(ts, list), new ReliveClient.ReadSink() {
            @Override public void begin(long readTs, int count) { assertEquals(ts, readTs); assertEquals(list.size(), count); }
            @Override public void entry(int scan, Protocol.Entry entry) { found.add(entry); }
        });
        return found;
    }

    private static Protocol.Scan point(String key) { return new Protocol.Scan(key, true, key, true, false, 1); }

    private static String key(int number) { return String.format(java.util.Locale.ROOT, "%08x", number); }

    private Layout layout() throws IOException {
        var layout = Layout.EMPTY;
        for (var event : store.events(shard, 0, store.head(shard).generation())) layout = layout.apply(event);
        return layout;
    }
    @Test public void writesAreVisibleToOtherClientsWhenTheyReturn() throws Exception {
        try (var writer = client(); var reader = client()) {
            writer.write("a", write("01", 5, "aa"));
            assertEquals(List.of(new Protocol.Entry("01", 5, "aa")), read(reader, 9));
            writer.write("a", write("01", 7, null));
            assertEquals(List.of(), read(reader, 9));
            assertEquals(List.of(new Protocol.Entry("01", 5, "aa")), read(reader, 6));
            assertEquals(List.of(new Protocol.Entry("01", 5, "aa")), read(reader, 6, point("01")));
        }
    }

    @Test public void manyClientsAndThreadsKeepEveryAcknowledgedWrite() throws Exception {
        int clients = 4, threads = 4, writes = 30;
        var pool = Executors.newFixedThreadPool(clients * threads);
        var expected = new TreeMap<String, String>();
        try {
            var start = new CountDownLatch(1);
            var futures = new ArrayList<Future<?>>();
            var opened = new ArrayList<ReliveClient>();
            for (int c = 0; c < clients; c++) opened.add(client());
            for (int c = 0; c < clients; c++) for (int t = 0; t < threads; t++) {
                var client = opened.get(c);
                int base = c * 10000 + t * 1000;
                for (int w = 0; w < writes; w++) expected.put(key(base + w), Integer.toHexString(0x10 + w).length() % 2 == 0 ? "00" : "0f");
                futures.add(pool.submit(() -> {
                    start.await();
                    for (int w = 0; w < writes; w++) client.write("a", write(key(base + w), 3, expected.get(key(base + w))));
                    return null;
                }));
            }
            start.countDown();
            for (var future : futures) future.get(60, TimeUnit.SECONDS);
            opened.forEach(ReliveClient::close);
        } finally {
            pool.shutdownNow();
        }
        try (var reader = client()) {
            var found = new TreeMap<String, String>();
            for (var entry : read(reader, 3)) found.put(entry.key(), entry.value());
            assertEquals(expected, found);
            for (String key : List.of(key(0), key(30003), key(33029))) {
                var one = read(reader, 3, point(key));
                assertEquals(expected.containsKey(key) ? 1 : 0, one.size());
            }
        }
    }

    @Test public void readsStartedAfterAnAcknowledgementAlwaysSeeIt() throws Exception {
        try (var writer = client(); var reader = client()) {
            for (int i = 0; i < 60; i++) {
                writer.write("a", write(key(i), 3, "aa"));
                assertEquals(i + 1, read(reader, 3).size());
            }
        }
    }

    @Test public void rotationSealsFullSegmentsAndKeepsEveryRow() throws Exception {
        var small = config(64 * 1024);
        int rows = 300;
        ReliveClient.initialize(small, store);
        try (var client = ReliveClient.openExisting(small, store)) {
            for (int i = 0; i < rows; i++) client.write("a", write(key(i), 3, "ab".repeat(1000)));
            assertTrue(client.stats().toString(), client.stats().rotations() > 3);
        }
        var layout = layout();
        assertTrue(layout.toString(), layout.segments().size() > 3);
        // Closing sealed the active segment and the unused spare, which holds nothing.
        assertTrue(layout.segments().stream().allMatch(Layout.Segment::sealed));
        long total = layout.segments().stream().mapToLong(Layout.Segment::rows).sum();
        assertEquals(rows, total);
        try (var reader = ReliveClient.openExisting(small, store)) {
            assertEquals(rows, read(reader, 3).size());
        }
    }

    @Test public void cachedReadyFilesAreReadEvenBeforeTheirActivation() throws Exception {
        try (var writer = client()) {
            writer.write("a", write("01", 5, "aa"));
            var ghost = UUID.randomUUID();
            store.land(shard, new LayoutEvent.Ready(UUID.randomUUID(), ghost, "ghost", 1));
            store.location = "cold-reader";
            try (var reader = client()) {
                // This cold layout has no prior absence evidence. Only the fresh-head query may skip the READY file.
                assertEquals(List.of(new Protocol.Entry("01", 5, "aa")), read(reader, 9));
                assertThrows(IOException.class, () -> read(reader, 9));
            } finally { store.location = store; }
        }
    }

    @Test public void aRotationSealsAndActivatesInOneEventAndItsWritesAreFound() throws Exception {
        var small = config(64 * 1024);
        ReliveClient.initialize(small, store);
        try (var writer = ReliveClient.openExisting(small, store); var reader = ReliveClient.openExisting(small, store)) {
            var keys = writeUntilRotated(writer, 0, 2);
            // A write after the rotation lands in the activated spare and is visible as soon as it returns.
            writer.write("a", write("ff00", 7, "cc"));
            assertEquals(List.of(new Protocol.Entry("ff00", 7, "cc")), read(reader, 9, point("ff00")));
            assertEquals(keys.size() + 1, read(reader, 9).size());
            var events = store.events(shard, 0, store.head(shard).generation());
            var rotations = events.stream().filter(LayoutEvent.Rotate.class::isInstance).map(LayoutEvent.Rotate.class::cast).toList();
            assertEquals("the first activation and two rotations", 3, rotations.size());
            assertEquals(List.of(), rotations.get(0).sealed());
            for (int i = 1; i < rotations.size(); i++) {
                // Each rotation seals the segment the previous one activated, at its full length.
                assertEquals(List.of(rotations.get(i - 1).activated()),
                        rotations.get(i).sealed().stream().map(LayoutEvent.Sealed::segment).toList());
                assertTrue(rotations.get(i).sealed().get(0).length() >= 64 * 1024);
            }
            assertTrue(events.stream().noneMatch(LayoutEvent.Seal.class::isInstance));
            var layout = layout();
            assertEquals(1, layout.segments().stream().filter(Layout.Segment::active).count());
            assertTrue(layout.segment(rotations.get(2).activated()).active());
        }
    }

    @Test public void unknownRotationOutcomesAreNeitherRepeatedNorLost() throws Exception {
        var small = config(64 * 1024);
        ReliveClient.initialize(small, store);
        // The first spare's registration lands after two unknown outcomes; a second landing would invalidate the log.
        store.inject(LayoutEvent.Ready.class, MemoryMetaStore.Fault.UNKNOWN_NOT_APPLIED, MemoryMetaStore.Fault.UNKNOWN_APPLIED);
        try (var writer = ReliveClient.openExisting(small, store)) {
            writer.write("a", write("00", 3, "aa"));
            // The rotation lands but its caller sees an unknown outcome, then a timeout before trying again.
            store.inject(LayoutEvent.Rotate.class, MemoryMetaStore.Fault.UNKNOWN_APPLIED, MemoryMetaStore.Fault.UNKNOWN_NOT_APPLIED);
            var keys = new ArrayList<>(writeUntilRotated(writer, 1, 1));
            keys.add("00");
            // Then every attempt of the next rotation fails: writes fail without writing until it lands once.
            store.inject(LayoutEvent.Rotate.class, java.util.Collections.nCopies(36, MemoryMetaStore.Fault.UNKNOWN_NOT_APPLIED)
                    .toArray(MemoryMetaStore.Fault[]::new));
            var failed = new ArrayList<String>();
            for (int i = 1000; writer.stats().rotations() < 2; i++) {
                if (i > 3000) fail("no rotation");
                try {
                    writer.write("a", write(key(i), 3, "ab".repeat(1000)));
                    keys.add(key(i));
                } catch (IOException unavailable) {
                    assertTrue(unavailable.getMessage(), unavailable.getMessage().contains("nothing was written"));
                    failed.add(key(i));
                }
            }
            assertFalse("a rotation was unavailable", failed.isEmpty());
            // A rotation can land while every attempt of its call reports failure; the next call confirms it.
            var faults = new ArrayList<>(java.util.Collections.nCopies(11, MemoryMetaStore.Fault.UNKNOWN_NOT_APPLIED));
            faults.add(MemoryMetaStore.Fault.UNKNOWN_APPLIED);
            faults.addAll(java.util.Collections.nCopies(12, MemoryMetaStore.Fault.UNKNOWN_NOT_APPLIED));
            store.inject(LayoutEvent.Rotate.class, faults.toArray(MemoryMetaStore.Fault[]::new));
            for (int i = 4000; writer.stats().rotations() < 3; i++) {
                if (i > 6000) fail("no rotation");
                try {
                    writer.write("a", write(key(i), 3, "ab".repeat(1000)));
                    keys.add(key(i));
                } catch (IOException unavailable) {
                    assertTrue(unavailable.getMessage(), unavailable.getMessage().contains("nothing was written"));
                }
            }
            writer.write("a", write("ff", 3, "bb"));
            keys.add("ff");
            var rotations = store.events(shard, 0, store.head(shard).generation()).stream()
                    .filter(LayoutEvent.Rotate.class::isInstance).map(LayoutEvent.Rotate.class::cast).toList();
            assertEquals("the first activation and three rotations, each once", 4, rotations.size());
            // No segment is skipped: each rotation seals the one the previous rotation activated.
            for (int i = 1; i < rotations.size(); i++)
                assertEquals(List.of(rotations.get(i - 1).activated()),
                        rotations.get(i).sealed().stream().map(LayoutEvent.Sealed::segment).toList());
            try (var reader = ReliveClient.openExisting(small, store)) {
                var found = read(reader, 9).stream().map(Protocol.Entry::key).toList();
                assertEquals(new java.util.TreeSet<>(keys), new java.util.TreeSet<>(found));
            }
        }
        assertEquals(0, count(Layout.State.ACTIVE) + count(Layout.State.READY));
    }

    @Test public void aFailedPreparationFailsTheWriteWithoutWritingAndIsRetried() throws Exception {
        var storage = storage();
        assertTrue(storage.toFile().setWritable(false));
        try (var client = client()) {
            org.junit.Assume.assumeFalse("file permissions do not apply", Files.isWritable(storage));
            // Opening prepared nothing; the first append retries the preparation and reports its failure.
            var failure = assertThrows(IOException.class, () -> client.write("a", write("01", 5, "aa")));
            assertTrue(failure.getMessage(), failure.getMessage().contains("nothing was written"));
            assertTrue(storage.toFile().setWritable(true));
            client.write("a", write("02", 5, "bb"));
            assertTrue(client.stats().preparationFailures() >= 1);
            assertEquals(List.of(new Protocol.Entry("02", 5, "bb")), read(client, 9));
        } finally {
            assertTrue(storage.toFile().setWritable(true));
        }
    }

    @Test public void aSlowPreparationTimesOutWithoutWritingAndLaterBecomesTheSpare() throws Exception {
        var impatient = config(1 << 20, 6_500);
        store.delay(LayoutEvent.Ready.class, 2_500);
        try (var client = ReliveClient.openExisting(impatient, store)) {
            var failure = assertThrows(IOException.class, () -> client.write("a", write("01", 5, "aa")));
            assertTrue(failure.getMessage(), failure.getMessage().contains("prepare_timeout_ms"));
            assertEquals(1, client.stats().timings().get("initial_activation_wait")[1]);
            assertEquals(0, count(Layout.State.ACTIVE));
            TestBounds.await("the slow preparation", () -> count(Layout.State.READY) == 1);
            // The finished preparation is used; no second file is created for this write.
            client.write("a", write("02", 5, "bb"));
            assertEquals(1, count(Layout.State.ACTIVE));
            assertEquals(List.of(new Protocol.Entry("02", 5, "bb")), read(client, 9));
        }
    }

    @Test public void closingDuringAPreparationSealsWhatItRegistered() throws Exception {
        store.delay(LayoutEvent.Ready.class, 300);
        UUID first;
        try (var client = client()) {
            client.write("a", write("01", 5, "aa"));
            first = layout().segments().stream().filter(Layout.Segment::active).findFirst().orElseThrow().id();
            // The spare's registration is still on its way when the client closes.
        }
        var layout = layout();
        assertEquals(layout.toString(), 2, layout.segments().size());
        assertTrue(layout.segments().stream().allMatch(Layout.Segment::sealed));
        assertEquals(1, layout.segment(first).rows());
        assertEquals(1, layout.segments().stream().filter(Layout.Segment::empty).count());
    }

    @Test public void consecutiveRotationsWaitForMissingSparesAndKeepEveryRow() throws Exception {
        var small = config(64 * 1024);
        ReliveClient.initialize(small, store);
        var keys = new ArrayList<String>();
        try (var writer = ReliveClient.openExisting(small, store)) {
            TestBounds.await("the initial segment", () -> count(Layout.State.READY) == 1);
            // Hold the first spare until rotation needs it, regardless of local write speed.
            store.beforeAppend = (target, event) -> {
                if (!target.equals(shard) || !(event instanceof LayoutEvent.Ready)) return;
                store.beforeAppend = null;
                try {
                    TestBounds.await("rotation waiting for its spare", () -> writer.stats().spareWaitsInFlight() > 0);
                } catch (Exception failure) {
                    throw new AssertionError(failure);
                }
            };
            keys.addAll(writeUntilRotated(writer, 0, 6));
            var stats = writer.stats();
            assertTrue(stats.toString(), stats.spareWaitsInFlight() > 0);
            assertEquals(0, stats.rotationFailures());
            assertEquals(stats.rotations(), stats.timings().get("rotation")[0]);
        }
        try (var reader = ReliveClient.openExisting(small, store)) {
            assertEquals(keys.size(), read(reader, 3).size());
        }
        assertTrue(layout().segments().stream().allMatch(Layout.Segment::sealed));
    }

    @Test public void aFailedWriteAbandonsItsSegmentAndLaterWritesUseANewOne() throws Exception {
        UUID abandoned;
        try (var client = client()) {
            client.write("a", write("01", 5, "aa"));
            abandoned = layout().segments().stream().filter(Layout.Segment::active).findFirst().orElseThrow().id();
            Thread.currentThread().interrupt(); // Closes the channel beneath the append.
            var failure = assertThrows(IOException.class, () -> client.write("a", write("02", 5, "bb")));
            assertTrue(failure.getMessage(), failure.getMessage().contains("retry the same rows"));
            Thread.interrupted();
            client.write("a", write("03", 5, "cc"));
            var layout = layout();
            assertTrue(layout.segment(abandoned).sealed());
            assertEquals(1, layout.segment(abandoned).rows());
            assertEquals(1, layout.segments().stream().filter(Layout.Segment::active).count());
        }
        var layout = layout();
        assertTrue(layout.segments().stream().allMatch(Layout.Segment::sealed));
        // Only the failed request may be missing; every acknowledged one is readable and nothing partial is.
        try (var reader = client()) {
            var keys = read(reader, 9).stream().map(Protocol.Entry::key).toList();
            assertTrue(keys.toString(), keys.containsAll(List.of("01", "03")));
        }
    }

    @Test public void replaysDeduplicateAndConflictsAreReported() throws Exception {
        try (var client = client(); var reader = client()) {
            client.write("a", write("01", 5, "aa"));
            client.write("a", write("01", 5, "aa"));
            assertEquals(List.of(new Protocol.Entry("01", 5, "aa")), read(reader, 9));
            assertThrows(ReliveClient.Conflict.class, () -> client.write("a", new Protocol.Write(List.of(
                    new Protocol.Mutation("01", 6, "aa"), new Protocol.Mutation("01", 6, "bb")))));
            client.write("a", write("01", 5, "bb"));
            assertThrows(IOException.class, () -> read(reader, 9));
        }
    }

    @Test public void bindingNamesOneInput() throws Exception {
        try (var client = client()) {
            client.bind("trace-a");
            client.bind("trace-a");
            assertThrows(ReliveClient.Conflict.class, () -> client.bind("trace-b"));
        }
        try (var other = client()) { assertThrows(ReliveClient.Conflict.class, () -> other.bind("trace-b")); }
    }

    @Test public void unregisteredFilesAndUnknownShardsAreInvisible() throws Exception {
        var directory = temporary.getRoot().toPath();
        var storage = Files.list(directory).filter(Files::isDirectory).findFirst().orElseThrow();
        Files.write(storage.resolve(UUID.randomUUID() + ".seg"), SegmentFormat.MAGIC);
        try (var client = client()) {
            assertEquals(List.of(), read(client, 5));
            assertThrows(IllegalArgumentException.class, () -> client.write("z", write("01", 1, "aa")));
        }
    }

    @Test public void shardsStaySeparate() throws Exception {
        try (var client = client()) {
            client.write("a", write("01", 5, "aa"));
            client.write("b", write("01", 5, "bb"));
            assertEquals(List.of(new Protocol.Entry("01", 5, "aa")), read(client, 9));
            var found = new ArrayList<Protocol.Entry>();
            client.stream("b", new Protocol.Read(9, List.of(new Protocol.Scan(null, false, null, false, false, 0))),
                    new ReliveClient.ReadSink() {
                        @Override public void begin(long ts, int scans) {}
                        @Override public void entry(int scan, Protocol.Entry entry) { found.add(entry); }
                    });
            assertEquals(List.of(new Protocol.Entry("01", 5, "bb")), found);
        }
    }

    @Test public void concurrentReadsReuseAYoungLayout() throws Exception {
        try (var client = client()) {
            client.write("a", write("01", 5, "aa"));
            TestBounds.await("the spare", () -> count(Layout.State.READY) == 1);
            long before = store.heads;
            var pool = Executors.newFixedThreadPool(8);
            try {
                var calls = new ArrayList<Future<List<Protocol.Entry>>>();
                for (int i = 0; i < 40; i++) calls.add(pool.submit(() -> read(client, 9)));
                for (var call : calls) assertEquals(List.of(new Protocol.Entry("01", 5, "aa")), call.get(20, TimeUnit.SECONDS));
            } finally { pool.shutdownNow(); }
            // Queries reuse the young layout; allow a periodic refresh or an in-flight preparation to finish.
            assertTrue("heads " + (store.heads - before), store.heads - before <= 2);
        }
    }

    @Test public void corruptedSegmentsFailReads() throws Exception {
        Path segment;
        try (var client = client()) {
            client.write("a", write("01", 5, "aa"));
            client.write("a", write("02", 5, "bb"));
            segment = Files.list(temporary.getRoot().toPath()).filter(Files::isDirectory).findFirst().orElseThrow()
                    .resolve(layout().segments().iterator().next().id() + ".seg");
        }
        // The client sealed on close, so the segment is fully inside its final length; the spare is empty.
        try (var channel = java.nio.channels.FileChannel.open(segment, java.nio.file.StandardOpenOption.WRITE)) {
            channel.write(java.nio.ByteBuffer.wrap(new byte[]{0x7f}), SegmentFormat.HEADER_BYTES + 6);
            channel.force(true);
        }
        try (var reader = client()) { assertThrows(IOException.class, () -> read(reader, 9)); }
    }

    private Layout.Segment sealedWith(String lower) throws IOException {
        return layout().segments().stream().filter(segment -> lower.equals(segment.lower())).findFirst().orElseThrow();
    }

    /**
     * Makes a segment's file unavailable to this process: renamed, and its writer's shared read descriptor, which
     * outlives the writer, forgotten, as in a process that never wrote it.
     */
    private void hide(Layout.Segment segment) throws IOException {
        var path = SegmentWriter.path(storage(), segment.id());
        LocalSegments.forget(store.catalog("demo").orElseThrow().storageId(), segment.id());
        Files.move(path, path.resolveSibling(path.getFileName() + ".hidden"));
    }

    private static long reads(ReliveClient client, String counter) { return client.stats().reads().get(counter); }

    /** A segment file holding one record of the rows, registered and activated as another writer's; returns its final length. */
    private long landActive(UUID id, String owner, SortedRun.Row... rows) throws IOException {
        try (var file = SegmentWriter.create(storage(), id)) {
            var sorted = new java.util.TreeSet<>(List.of(rows));
            file.append(SegmentFormat.encode(List.of(rows)), rows.length, sorted.stream().mapToLong(SortedRun.Row::ts).min().orElseThrow(),
                    sorted.stream().mapToLong(SortedRun.Row::ts).max().orElseThrow(), sorted.first().key(), sorted.last().key(), new ClientMetrics());
            store.land(shard, new LayoutEvent.Ready(UUID.randomUUID(), id, owner, 1));
            store.land(shard, new LayoutEvent.Rotate(UUID.randomUUID(), owner, List.of(), id, 2));
            return file.durable();
        }
    }

    @Test public void anActiveSegmentIsReadBeyondTheKeysItHeldEarlier() throws Exception {
        try (var writer = client(); var reader = ReliveClient.openExisting(config(1 << 20), store, true)) {
            for (int key = 0x10; key <= 0x20; key++) writer.write("a", write("%02x".formatted(key), 3, "aa"));
            TestBounds.await("the spare", () -> count(Layout.State.READY) == 1);
            // The reader decodes the active segment while it holds keys 10..20 only.
            assertEquals(17, read(reader, 9).size());
            assertEquals(List.of(), read(reader, 9, point("90")));
            long generation = store.generation(shard);
            writer.write("a", write("90", 4, "bb"));
            assertEquals("an append changes no layout", generation, store.generation(shard));
            assertEquals(List.of(new Protocol.Entry("90", 4, "bb")), read(reader, 9, point("90")));
            assertEquals(List.of(new Protocol.Entry("90", 4, "bb")), read(reader, 9, new Protocol.Scan("80", true, "a0", false, false, 0)));
            assertEquals(18, read(reader, 9).size());
            assertEquals(reads(reader, "layout_active"), reads(reader, "candidate_active"));
        }
    }

    @Test public void sealedSegmentsAreExcludedBeforeTheirFilesAreOpened() throws Exception {
        try (var low = client()) { for (int key = 0x10; key <= 0x20; key++) low.write("a", write("%02x".formatted(key), 5, "aa")); }
        try (var high = client()) { for (int key = 0x80; key <= 0x90; key++) high.write("a", write("%02x".formatted(key), 7, "bb")); }
        var lowSegment = sealedWith("10");
        var highSegment = sealedWith("80");
        assertEquals(List.of("20", "90"), List.of(lowSegment.upper(), highSegment.upper()));
        assertEquals(List.of(5L, 5L, 7L, 7L), List.of(lowSegment.minTs(), lowSegment.maxTs(), highSegment.minTs(), highSegment.maxTs()));
        hide(lowSegment);
        try (var reader = client()) {
            assertEquals(List.of(new Protocol.Entry("85", 7, "bb")), read(reader, 9, point("85")));
            assertEquals(17, read(reader, 9, new Protocol.Scan("20", false, null, false, true, 0)).size());
            assertEquals(List.of(), read(reader, 9, point("21"), point("ff")));
            // Four scans over two sealed segments with records: the first two keep the high one, the others none.
            assertEquals(8, reads(reader, "layout_sealed"));
            assertEquals(2, reads(reader, "candidate_sealed"));
            // The high segment is read through its writer's read descriptor, which outlives the writer, so nothing is
            // opened; opening the hidden low segment would have failed the read.
            assertEquals(0, reads(reader, "segment_opens"));
            var failure = assertThrows(IOException.class, () -> read(reader, 9, point("15")));
            assertTrue(String.valueOf(failure), String.valueOf(failure).contains(lowSegment.id().toString()));
        }
    }

    @Test public void onlySegmentsWhoseVersionsAreAllNewerThanTheReadAreSkipped() throws Exception {
        // One key's history over three sealed segments: a value, its deletion, and a reinsertion; and an older key.
        try (var first = client()) { first.write("a", new Protocol.Write(List.of(new Protocol.Mutation("50", 5, "aa"), new Protocol.Mutation("60", 5, "cc")))); }
        try (var second = client()) { second.write("a", write("50", 7, null)); }
        try (var third = client()) { third.write("a", write("50", 9, "bb")); }
        var newest = layout().segments().stream().filter(segment -> segment.minTs() == 9).findFirst().orElseThrow();
        // Hidden before any read: the process cache cannot hold it, so a read that needs it fails.
        hide(newest);
        var everything = new Protocol.Scan(null, false, null, false, false, 0);
        try (var reader = client()) {
            assertEquals(List.of(), read(reader, 4, everything));
            assertEquals(List.of(new Protocol.Entry("50", 5, "aa"), new Protocol.Entry("60", 5, "cc")), read(reader, 6, everything));
            assertEquals(List.of(new Protocol.Entry("50", 5, "aa")), read(reader, 6, point("50")));
            // The tombstone's segment holds only the deletion, so its key bounds must cover it.
            assertEquals(List.of(), read(reader, 8, point("50")));
            assertEquals(List.of(new Protocol.Entry("60", 5, "cc")), read(reader, 8, new Protocol.Scan("40", true, "70", true, false, 0)));
            assertThrows(IOException.class, () -> read(reader, 9, point("50")));
        }
        var path = SegmentWriter.path(storage(), newest.id());
        Files.move(path.resolveSibling(path.getFileName() + ".hidden"), path);
        try (var reader = client()) {
            assertEquals(List.of(new Protocol.Entry("50", 9, "bb"), new Protocol.Entry("60", 5, "cc")), read(reader, 10, everything));
            // A segment wholly older than the read still holds the visible version of 60.
            assertEquals(List.of(new Protocol.Entry("60", 5, "cc")), read(reader, 10, point("60")));
            assertEquals(List.of(), read(reader, 8, everything, point("50")).stream().filter(entry -> entry.key().equals("50")).toList());
        }
    }

    @Test public void oversizedSegmentKeysLeaveTheirBoundsUnbounded() throws Exception {
        var id = UUID.randomUUID();
        String key = "15".repeat(1025);
        long length = landActive(id, "fixture", new SortedRun.Row(key, 5, "aa"));
        store.land(shard, new LayoutEvent.Seal(UUID.randomUUID(), "fixture",
                List.of(new LayoutEvent.Sealed(id, length, 1, 5, 5, null, null)), 3));
        try (var reader = client()) {
            assertEquals(List.of(new Protocol.Entry(key, 5, "aa")), read(reader, 9, point(key)));
            assertEquals(List.of(), read(reader, 9, point("90")));
            assertEquals(2, reads(reader, "candidate_sealed"));
            assertEquals(List.of(), read(reader, 4, point("90")));
            assertEquals("its timestamps still exclude it", 2, reads(reader, "candidate_sealed"));
        }
    }

    @Test public void segmentStatisticsThatContradictTheRecordsFailTheReadsThatLoadThem() throws Exception {
        var id = UUID.randomUUID();
        long length = landActive(id, "other", new SortedRun.Row("15", 5, "aa"), new SortedRun.Row("25", 5, "bb"));
        store.land(shard, new LayoutEvent.Seal(UUID.randomUUID(), "other", List.of(new LayoutEvent.Sealed(id, length, 2, 5, 5, "10", "20")), 3));
        try (var reader = client()) {
            var failure = assertThrows(IOException.class, () -> read(reader, 9, point("15")));
            assertTrue(failure.getMessage(), failure.getMessage().contains("differs from its seal"));
        }
    }

    @Test public void openingAClientPreparesOneEmptySegmentAndClosingSealsIt() throws Exception {
        UUID prepared;
        try (var client = client()) {
            TestBounds.await("the primed spare", () -> count(Layout.State.READY) == 1);
            prepared = layout().segments().stream().filter(Layout.Segment::ready).findFirst().orElseThrow().id();
            assertEquals("no write was sent", 0, client.stats().writes());
        }
        var sealed = layout().segment(prepared);
        assertNotNull(sealed);
        assertTrue(sealed.toString(), sealed.sealed());
        assertTrue(sealed.empty());
    }

    @Test public void ordinaryAppendsTouchNoMetadata() throws Exception {
        try (var writer = client()) {
            writer.write("a", write("01", 1, "aa"));
            // The primed spare became active; the replacement spare is registered. Wait until no publication is in flight.
            TestBounds.await("the replacement spare", () -> count(Layout.State.ACTIVE) == 1 && count(Layout.State.READY) == 1);
            long appends, heads, publications;
            for (int attempt = 0; ; attempt++) {
                appends = store.appends;
                heads = store.heads;
                publications = writer.stats().publications();
                Thread.sleep(50);
                if (appends == store.appends && heads == store.heads
                        && publications == writer.stats().publications()) break;
                assertTrue("publications settle before the appends", attempt < 20);
            }
            long refreshes = TestBounds.layoutRefreshes();
            for (int i = 0; i < 50; i++) writer.write("a", write(key(i), 2, "bb"));
            assertEquals("appends " + appends + " -> " + store.appends, appends, store.appends);
            assertEquals(publications, writer.stats().publications());
            assertEquals(0, writer.stats().rotations());
            // The background refresh may read the head on its own schedule; no append caused one.
            assertTrue("head reads " + heads + " -> " + store.heads + " over " + (TestBounds.layoutRefreshes() - refreshes) + " refreshes",
                    store.heads - heads <= TestBounds.layoutRefreshes() - refreshes);
        }
    }

    @Test public void mapOfMultiplePointsAndLimits() throws Exception {
        try (var client = client()) {
            for (int i = 0; i < 20; i++) client.write("a", write(key(i), 3, "0" + i % 10));
            var scans = new Protocol.Scan[]{point(key(3)), point(key(99)), point(key(7))};
            assertEquals(List.of(new Protocol.Entry(key(3), 3, "03"), new Protocol.Entry(key(7), 3, "07")), read(client, 3, scans));
            var limited = new Protocol.Scan(key(5), true, key(10), false, false, 2);
            assertEquals(List.of(new Protocol.Entry(key(5), 3, "05"), new Protocol.Entry(key(6), 3, "06")), read(client, 3, limited));
            var reverse = new Protocol.Scan(key(5), true, key(10), false, true, 2);
            assertEquals(List.of(new Protocol.Entry(key(9), 3, "09"), new Protocol.Entry(key(8), 3, "08")), read(client, 3, reverse));
        }
    }
}
