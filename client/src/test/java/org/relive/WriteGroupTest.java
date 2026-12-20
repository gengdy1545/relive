package org.relive;

import org.junit.After;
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
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.*;

/**
 * Writes of one client that queue while a record is being forced share the next record and its force. Each keeps its
 * rows whole, and the writes of a record share its outcome without affecting records acknowledged before it.
 */
public class WriteGroupTest {
    @Rule public TemporaryFolder temporary = new TemporaryFolder();
    private MemoryMetaStore store;
    private ExecutorService pool;

    @Before public void initialize() throws IOException {
        store = new MemoryMetaStore();
        ReliveClient.initialize(config(1 << 20, SegmentFormat.MAX_PAYLOAD_BYTES), store);
        pool = Executors.newCachedThreadPool();
    }

    @After public void close() {
        pool.shutdownNow();
    }

    private ReliveClientConfig config(long segmentBytes, int maxRecordBytes) {
        var database = new ReliveClientConfig.Database("dynamodb", "unused", "ns", URI.create("http://127.0.0.1:1"), "us-east-1", null, null, null, 2000, 2);
        return new ReliveClientConfig(temporary.getRoot().toPath(), "demo", List.of("a"), database, 12, 500,
                maxRecordBytes, segmentBytes, ReliveClientConfig.DEFAULT_SEGMENT_ROWS, 30_000, 64 << 20, 256 * 1024, null, ReliveClientConfig.Maintenance.DEFAULTS);
    }

    private static String key(int number) { return String.format(java.util.Locale.ROOT, "%08x", number); }

    @Test(timeout = 25000) public void switchingKeepsTheSameClientAndRequiresAHealthyWriter() throws Exception {
        var c = config(1 << 20, SegmentFormat.MAX_PAYLOAD_BYTES);
        var client = ReliveClient.openExisting(c, store);
        try (client; var reader = ReliveClient.openExisting(c, store, true)) {
            assertThrows(IOException.class, () -> reader.switchGroupWait("a", 0, 1000));
            client.write("a", write(1, 1));
            var initial = client.switchGroupWait("a", 0, 1000);
            assertEquals(4, initial.targetRequests());
            assertThrows(IOException.class, () -> client.switchGroupWait("a", 0, 0));
            var same = client.switchGroupWait("a", 1000, 1000);
            assertEquals(new ReliveClient.GroupWait(initial.writerId(), 1000, 1000, 4), same);
            var changed = client.switchGroupWait("a", 1000, 0);
            assertEquals(new ReliveClient.GroupWait(initial.writerId(), 1000, 0, 4), changed);
            assertEquals(1, client.write("a", write(2, 1)).rows());
            assertEquals(List.of(key(1), key(2)), new ArrayList<>(read(reader).keySet()));
            assertEquals(2, client.stats().fineTimings().get("append_fsync")[0]);
        }
        assertThrows(IOException.class, () -> client.switchGroupWait("a", 0, 1000));
    }

    @Test(timeout = 25000) public void boundedWaitGroupsConcurrentRequestsAndDrainsASingleton() throws Exception {
        var c = config(1 << 20, SegmentFormat.MAX_PAYLOAD_BYTES);
        var grouped = new ReliveClientConfig(c.cfsRoot(), c.index(), c.shards(), c.metastore(), c.publicationAttempts(),
                c.fileVisibilityTimeoutMillis(), c.maxRecordBytes(), c.segmentBytes(), c.segmentRows(), c.prepareTimeoutMillis(),
                c.readCacheBytes(), c.readAheadBytes(), c.objectStore(), c.maintenance(), c.reads(),
                new ReliveClientConfig.GroupCommit(100_000, 4));
        try (var client = ReliveClient.openExisting(grouped, store)) {
            client.write("a", write(0, 1));
            var arrived = new java.util.concurrent.CyclicBarrier(4);
            var results = new ArrayList<Future<Protocol.Ack>>();
            var forcing = new CountDownLatch(1);
            var release = new CountDownLatch(1);
            ForceChannel.beforeForce(client, "a", () -> {
                forcing.countDown();
                try { release.await(5, TimeUnit.SECONDS); }
                catch (InterruptedException e) { throw new IOException(e); }
            });
            try {
                for (int i = 1; i <= 4; ++i) {
                    var request = write(i * 32, 32);
                    results.add(pool.submit(() -> {
                        arrived.await(5, TimeUnit.SECONDS);
                        return client.write("a", request);
                    }));
                }
                assertTrue(forcing.await(5, TimeUnit.SECONDS));
                for (var result : results) assertFalse(result.isDone());
            } finally {
                release.countDown();
            }
            for (var result : results) assertEquals(32, result.get(5, TimeUnit.SECONDS).rows());
            assertEquals(1, submit(client, write(200, 1)).get(5, TimeUnit.SECONDS).rows());
            var active = layout().segments().stream().filter(Layout.Segment::active).findFirst().orElseThrow();
            assertEquals(List.of(1, 128, 1), records(file(active)));
            assertEquals(130, read(client).size());
        }
    }

    /** A write of {@code rows} rows with consecutive keys from {@code first}, at timestamp 3. */
    private static Protocol.Write write(int first, int rows) {
        var mutations = new ArrayList<Protocol.Mutation>();
        for (int i = 0; i < rows; i++) mutations.add(new Protocol.Mutation(key(first + i), 3, "ab"));
        return new Protocol.Write(mutations);
    }

    private static Map<String, Long> read(ReliveClient client) throws IOException {
        var found = new TreeMap<String, Long>();
        client.stream("a", new Protocol.Read(9, List.of(new Protocol.Scan(null, false, null, false, false, 0))), new ReliveClient.ReadSink() {
            @Override public void begin(long ts, int scans) {}
            @Override public void entry(int scan, Protocol.Entry entry) { found.put(entry.key(), entry.ts()); }
        });
        return found;
    }

    private Layout layout() throws IOException {
        var shard = new MetaStore.Shard("demo", "a");
        var layout = Layout.EMPTY;
        for (var event : store.events(shard, 0, store.head(shard).generation())) layout = layout.apply(event);
        return layout;
    }

    /** The row counts of a segment file's records, in order. */
    private Path file(Layout.Segment segment) throws IOException {
        var storage = store.catalog("demo").orElseThrow().storageId().toString();
        return temporary.getRoot().toPath().resolve(storage).resolve(segment.id() + ".seg");
    }

    private static List<Integer> records(Path file) throws IOException {
        var data = Files.readAllBytes(file);
        var counts = new ArrayList<Integer>();
        for (int position = SegmentFormat.HEADER_BYTES; position < data.length; ) {
            var parsed = SegmentFormat.parse(data, position);
            assertEquals(SegmentFormat.Status.COMPLETE, parsed.status());
            counts.add(parsed.rows().size());
            position = parsed.next();
        }
        return counts;
    }

    /** Holds the first force until released, so later writes queue behind it. */
    private static CountDownLatch holdFirstForce(ReliveClient client) {
        var release = new CountDownLatch(1);
        var forces = new AtomicInteger();
        ForceChannel.beforeForce(client, "a", () -> {
            if (forces.getAndIncrement() == 0) {
                try { release.await(10, TimeUnit.SECONDS); }
                catch (InterruptedException interrupted) { throw new IOException(interrupted); }
            }
        });
        return release;
    }

    private Future<Protocol.Ack> submit(ReliveClient client, Protocol.Write write) {
        return pool.submit((Callable<Protocol.Ack>) () -> client.write("a", write));
    }
    @Test public void writesQueuedBehindAForceShareTheNextRecordAndStayWhole() throws Exception {
        try (var client = ReliveClient.openExisting(config(1 << 20, SegmentFormat.MAX_PAYLOAD_BYTES), store)) {
            client.write("a", write(0, 1)); // activates the segment
            var release = holdFirstForce(client);
            var first = submit(client, write(100, 2));
            Thread.sleep(200);
            var queued = new ArrayList<Future<Protocol.Ack>>();
            for (int w = 0; w < 6; w++) queued.add(submit(client, write(1000 + 100 * w, 3)));
            Thread.sleep(500);
            release.countDown();
            assertEquals(2, first.get(10, TimeUnit.SECONDS).rows());
            for (var write : queued) assertEquals(3, write.get(10, TimeUnit.SECONDS).rows());
            var found = read(client);
            assertEquals(1 + 2 + 6 * 3, found.size());
            var stats = client.stats();
            assertEquals(8, stats.writes());
            // One record and force each for the activating write, the held write and the six queued behind it.
            assertEquals(3, stats.timings().get("append_fsync")[0]);
            var active = layout().segments().stream().filter(Layout.Segment::active).findFirst().orElseThrow();
            assertEquals(List.of(1, 2, 18), records(file(active)));
        }
        var sealed = layout().segments().stream().filter(Layout.Segment::sealed).filter(s -> s.rows() > 0).findFirst().orElseThrow();
        assertEquals(21, sealed.rows());
    }

    @Test public void aSingleWriteKeepsTheBytesOfItsOwnRecord() {
        var rows = new ArrayList<SortedRun.Row>();
        for (int i = 0; i < 5; i++) rows.add(new SortedRun.Row(key(i), i, i == 3 ? null : "0a0b"));
        assertArrayEquals(SegmentFormat.encode(rows), SegmentFormat.record(List.of(SegmentFormat.rows(rows, SegmentFormat.MAX_PAYLOAD_BYTES))));
        // Two writes in one record parse as the rows of both, each whole.
        var other = List.of(new SortedRun.Row(key(9), 7, "ff"));
        byte[] record = SegmentFormat.record(List.of(SegmentFormat.rows(rows, SegmentFormat.MAX_PAYLOAD_BYTES),
                SegmentFormat.rows(other, SegmentFormat.MAX_PAYLOAD_BYTES)));
        var data = new byte[SegmentFormat.HEADER_BYTES + record.length];
        System.arraycopy(record, 0, data, SegmentFormat.HEADER_BYTES, record.length);
        var parsed = SegmentFormat.parse(data, SegmentFormat.HEADER_BYTES);
        var expected = new ArrayList<>(rows);
        expected.addAll(other);
        assertEquals(expected, parsed.rows());
    }

    @Test public void aFailedForceFailsEveryWriteOfItsRecordAndNoAcknowledgedWrite() throws Exception {
        List<Future<Protocol.Ack>> queued = new ArrayList<>();
        try (var client = ReliveClient.openExisting(config(1 << 20, SegmentFormat.MAX_PAYLOAD_BYTES), store)) {
            client.write("a", write(0, 1));
            var release = new CountDownLatch(1);
            var forces = new AtomicInteger();
            // The held record is acknowledged; the record of the writes queued behind it fails its force.
            ForceChannel.beforeForce(client, "a", () -> {
                int force = forces.getAndIncrement();
                if (force == 0) {
                    try { release.await(10, TimeUnit.SECONDS); }
                    catch (InterruptedException interrupted) { throw new IOException(interrupted); }
                } else if (force == 1) throw new IOException("injected force failure");
            });
            var held = submit(client, write(100, 2));
            Thread.sleep(200);
            for (int w = 0; w < 4; w++) queued.add(submit(client, write(1000 + 100 * w, 3)));
            Thread.sleep(500);
            release.countDown();
            held.get(10, TimeUnit.SECONDS);
            for (var write : queued) {
                var failure = assertThrows(java.util.concurrent.ExecutionException.class, () -> write.get(10, TimeUnit.SECONDS));
                assertTrue(failure.getCause().getMessage(), failure.getCause().getMessage().contains("Write outcome unknown; retry the same rows"));
            }
            assertThrows(IOException.class, () -> client.switchGroupWait("a", 0, 1000));
            // The next write goes to a new segment. The failed one seals after the two acknowledged records.
            client.write("a", write(5000, 1));
            assertThrows(IOException.class, () -> client.switchGroupWait("a", 0, 1000));
        }
        var layout = layout();
        assertTrue(layout.segments().stream().allMatch(Layout.Segment::sealed));
        try (var reader = ReliveClient.openExisting(config(1 << 20, SegmentFormat.MAX_PAYLOAD_BYTES), store)) {
            var found = read(reader);
            assertEquals(List.of(key(0), key(100), key(101), key(5000)), new ArrayList<>(found.keySet()));
            // Repeating the failed writes with the same rows is safe; each appears once.
            for (int w = 0; w < 4; w++) reader.write("a", write(1000 + 100 * w, 3));
            for (int w = 0; w < 4; w++) reader.write("a", write(1000 + 100 * w, 3));
            assertEquals(4 + 12, read(reader).size());
        }
    }

    @Test public void anUnavailableRotationFailsEveryWriteOfTheGroupWithoutWriting() throws Exception {
        var small = config(64 * 1024, SegmentFormat.MAX_PAYLOAD_BYTES);
        var unavailable = new java.util.concurrent.atomic.AtomicBoolean();
        store.beforeAppend = (shard, event) -> {
            if (unavailable.get() && event instanceof LayoutEvent.Rotate) throw new IllegalStateException("injected unavailable metadata");
        };
        try (var client = ReliveClient.openExisting(small, store)) {
            client.write("a", write(0, 1));
            var release = holdFirstForce(client);
            // This write fills the segment, so the writes queued behind its force need a rotation, which fails.
            var filling = new ArrayList<Protocol.Mutation>();
            for (int i = 0; i < 80; i++) filling.add(new Protocol.Mutation(key(100 + i), 3, "ab".repeat(1000)));
            var full = submit(client, new Protocol.Write(filling));
            Thread.sleep(200);
            unavailable.set(true);
            var queued = new ArrayList<Future<Protocol.Ack>>();
            for (int w = 0; w < 4; w++) queued.add(submit(client, write(1000 + 100 * w, 3)));
            Thread.sleep(500);
            release.countDown();
            full.get(10, TimeUnit.SECONDS);
            for (var write : queued) {
                var failure = assertThrows(java.util.concurrent.ExecutionException.class, () -> write.get(30, TimeUnit.SECONDS));
                assertTrue(failure.getCause().getMessage(), failure.getCause().getMessage().contains("nothing was written"));
            }
            assertTrue(client.stats().rotationFailures() > 0);
            unavailable.set(false);
            client.write("a", write(5000, 1));
        }
        try (var reader = ReliveClient.openExisting(small, store)) {
            var found = read(reader);
            assertEquals(1 + 80 + 1, found.size());
            for (int w = 0; w < 4; w++) assertFalse(found.containsKey(key(1000 + 100 * w)));
        }
    }

    @Test public void recordsStayWithinTheRowAndByteLimitsAndNeverSplitAWrite() throws Exception {
        // 64 KiB records: a 4,000-row write of 22-byte rows is 88 KB, too large; 2,000 rows (44 KB) fit one record alone.
        var limited = config(16 << 20, 64 * 1024);
        try (var client = ReliveClient.openExisting(limited, store)) {
            client.write("a", write(0, 1));
            var release = holdFirstForce(client);
            var held = submit(client, write(100, 1));
            Thread.sleep(200);
            var queued = new ArrayList<Future<Protocol.Ack>>();
            for (int w = 0; w < 5; w++) queued.add(submit(client, write(10_000 * (w + 1), 2_000)));
            for (int w = 0; w < 5; w++) queued.add(submit(client, write(100_000 + 10 * w, 1)));
            Thread.sleep(500);
            release.countDown();
            held.get(10, TimeUnit.SECONDS);
            for (var write : queued) write.get(10, TimeUnit.SECONDS);
            var active = layout().segments().stream().filter(Layout.Segment::active).findFirst().orElseThrow();
            var counts = records(file(active));
            assertEquals(1 + 1 + 5 * 2_000 + 5, counts.stream().mapToInt(Integer::intValue).sum());
            for (int count : counts) {
                assertTrue(counts.toString(), count <= SegmentFormat.MAX_ROWS);
                // Every record holds whole writes: some number of 2,000-row writes and single rows.
                assertTrue(counts.toString(), count % 2_000 <= 5);
            }
            assertTrue("large writes do not share a 64 KiB record: " + counts, counts.stream().noneMatch(c -> c >= 4_000));
            assertEquals(1 + 1 + 5 * 2_000 + 5, read(client).size());
        }
    }

    @Test public void aWriteThatFindsNothingBeingWrittenGoesAloneWithoutWaiting() throws Exception {
        try (var client = ReliveClient.openExisting(config(1 << 20, SegmentFormat.MAX_PAYLOAD_BYTES), store)) {
            client.write("a", write(300, 1));
            long forces = client.stats().timings().get("append_fsync")[0];
            client.write("a", write(400, 1));
            Thread.sleep(100);
            client.write("a", write(500, 1));
            assertEquals(forces + 2, client.stats().timings().get("append_fsync")[0]);
        }
    }

    @Test public void conflictingWritesInOneRecordFailReadsAsInSeparateRecords() throws Exception {
        try (var client = ReliveClient.openExisting(config(1 << 20, SegmentFormat.MAX_PAYLOAD_BYTES), store)) {
            client.write("a", write(0, 1));
            var release = holdFirstForce(client);
            var held = submit(client, write(100, 1));
            Thread.sleep(200);
            var same = submit(client, new Protocol.Write(List.of(new Protocol.Mutation(key(7), 5, "aa"))));
            var replay = submit(client, new Protocol.Write(List.of(new Protocol.Mutation(key(7), 5, "aa"))));
            Thread.sleep(300);
            release.countDown();
            held.get(10, TimeUnit.SECONDS);
            same.get(10, TimeUnit.SECONDS);
            replay.get(10, TimeUnit.SECONDS);
            // Identical copies in one record are one version.
            assertEquals(Map.of(key(0), 3L, key(100), 3L, key(7), 5L), read(client));
            var conflicting = holdFirstForce(client);
            var held2 = submit(client, write(200, 1));
            Thread.sleep(200);
            var a = submit(client, new Protocol.Write(List.of(new Protocol.Mutation(key(8), 5, "aa"))));
            var b = submit(client, new Protocol.Write(List.of(new Protocol.Mutation(key(8), 5, "bb"))));
            Thread.sleep(300);
            conflicting.countDown();
            held2.get(10, TimeUnit.SECONDS);
            a.get(10, TimeUnit.SECONDS);
            b.get(10, TimeUnit.SECONDS);
            assertThrows(IOException.class, () -> read(client));
        }
    }
}
