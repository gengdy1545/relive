package org.relive;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.IntStream;

import static org.junit.Assert.*;

public class PointBatchTest {
    @Rule public TemporaryFolder temporary = new TemporaryFolder();

    private static String key(int i) { return String.format("%08x", i); }
    private static Protocol.Scan point(int i) {
        return new Protocol.Scan(key(i), true, key(i), true, false, 1);
    }

    private static class Objects extends MemoryObjectStore {
        final AtomicInteger active = new AtomicInteger(), peak = new AtomicInteger(), data = new AtomicInteger();
        final CountDownLatch overlap;
        CountDownLatch pause;

        Objects(int width) { overlap = new CountDownLatch(width); }

        @Override public SortedRun.Input open(String name, long size) throws IOException {
            var in = super.open(name, size);
            return new SortedRun.Input() {
                public long size() throws IOException { return in.size(); }
                public ByteBuffer read(int bytes, long offset) throws IOException {
                    if (offset + bytes == size) return in.read(bytes, offset);
                    data.incrementAndGet();
                    peak.accumulateAndGet(active.incrementAndGet(), Math::max);
                    try {
                        overlap.countDown();
                        if (!overlap.await(3, TimeUnit.SECONDS)) throw new IOException("Missing parallel data reads");
                        if (pause != null && offset < 120000 && !pause.await(5, TimeUnit.SECONDS))
                            throw new IOException("Blocked first wave");
                        return in.read(bytes, offset);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new IOException(e);
                    } finally {
                        active.decrementAndGet();
                    }
                }
                public void close() throws IOException { in.close(); }
            };
        }
    }

    private ReliveClient reader(Objects objects, boolean batched) throws Exception {
        return reader(objects, batched, false, 1);
    }

    private ReliveClient reader(Objects objects, boolean batched, boolean withL0, int files) throws Exception {
        Path root = temporary.newFolder().toPath();
        var db = new ReliveClientConfig.Database("dynamodb", "unused", "ns", null, "us-east-1",
                null, null, null, 2000, 0);
        var config = new ReliveClientConfig(root, "demo", List.of("a"), db, 12, 10);
        var store = new MemoryMetaStore();
        var storage = ReliveClient.initialize(config, store).storageId();
        var runs = new ArrayList<Layout.Run>();
        for (int f = 0; f < files; f++) {
            var id = UUID.randomUUID();
            var path = root.resolve("sample-" + f + ".sst");
            // Each block contains two rows. Odd keys are absent.
            int first = f * 256;
            int[] n = {0};
            var written = SortedRun.writeFile(path, () -> {
                int i = n[0]++;
                return i == 128 ? null : new SortedRun.Row(key(first + 2 * i), 4, "ac".repeat(8192));
            }, 128);
            objects.put(ReliveClient.objectName(storage, id), path);
            runs.add(new Layout.Run(id, 1, written.bytes(), 128, key(first), key(first + 254), 4, 4));
        }
        store.land(new MetaStore.Shard("demo", "a"), new LayoutEvent.Lower(UUID.randomUUID(),
                UUID.randomUUID(), List.of(), List.of(), runs, 1));
        if (withL0) {
            var local = UUID.randomUUID();
            var rows = List.of(new SortedRun.Row(key(2), 8, null), new SortedRun.Row(key(10), 8, "")).iterator();
            var file = SortedRun.writeFile(root.resolve(storage.toString()).resolve(local + ".sst"),
                    () -> rows.hasNext() ? rows.next() : null, 2);
            var newer = new Layout.Run(local, 0, file.bytes(), 2, key(2), key(10), 8, 8);
            store.land(new MetaStore.Shard("demo", "a"), new LayoutEvent.Flush(UUID.randomUUID(),
                    UUID.randomUUID(), List.of(), List.of(newer), 2));
        }
        String flag = "relive.experimental.batchPoints";
        String prior = System.setProperty(flag, Boolean.toString(batched));
        try { return ReliveClient.openExisting(config, store, objects, true); }
        finally {
            if (prior == null) System.clearProperty(flag);
            else System.setProperty(flag, prior);
        }
    }

    private void verify(ReliveClient client, int... keys) throws Exception {
        var expected = new ArrayList<Integer>();
        for (int j = 0; j < keys.length; j++) if (keys[j] % 2 == 0) expected.add(j);
        var received = new ArrayList<Integer>();
        client.stream("a", new Protocol.Read(9, Arrays.stream(keys).mapToObj(PointBatchTest::point).toList()),
                new ReliveClient.ReadSink() {
                    @Override public void begin(long ts, int scans) { assertEquals(keys.length, scans); }
                    @Override public void entry(int number, Protocol.Entry row) {
                        assertEquals(new Protocol.Entry(key(keys[number]), 4, "ac".repeat(8192)), row);
                        received.add(number);
                    }
                });
        assertEquals(expected, received);
    }

    @Test public void coldSeparatedBlocksOverlapAndDuplicatesRetainRequestOrder() throws Exception {
        var objects = new Objects(4);
        try (var client = reader(objects, true)) {
            verify(client, 18, 2, 10, 26, 2, 34, 50, 42, 58, 9);
            assertEquals(4, objects.peak.get());
            assertEquals(8, objects.data.get());
            verify(client, 10, 2, 10, 50);
            assertEquals(8, objects.data.get());
        }
    }

    @Test public void overlapAcrossFilesKeepsEachBlockInItsOwnRun() throws Exception {
        var objects = new Objects(4);
        try (var client = reader(objects, true, false, 4)) {
            verify(client, 514, 258, 2, 770, 2, 774, 6, 262, 518);
            assertEquals(4, objects.peak.get());
            assertEquals(4, objects.data.get());
            verify(client, 518, 262, 2, 770, 514);
            assertEquals(4, objects.data.get());
        }
    }

    @Test(timeout = 10000) public void publishOpeningHitBeforeAnotherOpenBlocks() throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var objects = new Objects(0) {
            private final AtomicInteger opens = new AtomicInteger();

            @Override public SortedRun.Input open(String name, long size) throws IOException {
                if (opens.incrementAndGet() == 2) {
                    entered.countDown();
                    try {
                        if (!release.await(5, TimeUnit.SECONDS)) throw new IOException("Blocked directory");
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new IOException(e);
                    }
                }
                return super.open(name, size);
            }
        };
        try (var client = reader(objects, true, false, 2)) {
            var owner = CompletableFuture.runAsync(() -> {
                try { verify(client, 254, 258); }
                catch (Exception e) { throw new java.util.concurrent.CompletionException(e); }
            }, IoExecutor.POOL);
            try {
                assertTrue(entered.await(2, TimeUnit.SECONDS));
                verify(client, 254);
                assertEquals(0, objects.data.get());
            } finally {
                release.countDown();
                owner.get(2, TimeUnit.SECONDS);
            }
            assertEquals(1, objects.data.get());
        }
    }

    @Test public void combineHotHitsWithColdMissesWithoutRereadingOrBridging() throws Exception {
        var objects = new Objects(0);
        try (var client = reader(objects, true)) {
            verify(client, 6, 14);
            assertEquals(2, objects.data.get());
            verify(client, 6, 14, 2, 6, 10, 14, 18, 22);
            assertEquals(5, objects.data.get()); // 2, 10 and the contiguous pair 18/22
            verify(client, 22, 14, 10, 6, 2, 2, 18, 14);
            assertEquals(5, objects.data.get());
        }
    }

    @Test public void joinOnlyTouchingDemand() throws Exception {
        for (boolean batch : new boolean[]{false, true}) {
            var objects = new Objects(0);
            try (var client = reader(objects, batch)) {
                verify(client, 14, 10, 2, 6, 18, 30, 26, 34);
                assertEquals(batch ? 2 : 8, objects.data.get());
                assertEquals(0, objects.active.get());
            }
        }
    }

    @Test public void excludeCompleteOpeningHitsAndBoundJoinedBytes() throws Exception {
        var objects = new Objects(0);
        try (var client = reader(objects, true)) {
            verify(client, 242, 246, 250, 254);
            assertEquals(1, objects.data.get());
            verify(client, IntStream.range(0, 16).map(i -> i * 4 + 2).toArray());
            assertEquals(3, objects.data.get()); // Sixteen framed blocks exceed 256 KiB.
        }
    }

    @Test public void overlappingL0KeepsSerialOrderAndDeletionSemantics() throws Exception {
        var objects = new Objects(0);
        try (var client = reader(objects, true, true, 1)) {
            int[] keys = {2, 10, 18, 26, 34, 42};
            var received = new ArrayList<Integer>();
            var scans = Arrays.stream(keys).mapToObj(PointBatchTest::point).toList();
            client.stream("a", new Protocol.Read(9, scans), new ReliveClient.ReadSink() {
                @Override public void begin(long ts, int count) { assertEquals(keys.length, count); }
                @Override public void entry(int i, Protocol.Entry row) {
                    assertEquals(new Protocol.Entry(key(keys[i]), i == 1 ? 8 : 4, i == 1 ? "" : "ac".repeat(8192)), row);
                    received.add(i);
                }
            });
            assertEquals(List.of(1, 2, 3, 4, 5), received);
            assertEquals(4, objects.data.get());
            assertEquals(1, objects.peak.get());
        }
    }

    @Test(timeout = 10000) public void unstartedReadsCannotHoldUpAnotherQuery() throws Exception {
        var objects = new Objects(4);
        objects.pause = new CountDownLatch(1);
        try (var client = reader(objects, true)) {
            var failure = new AtomicReference<Throwable>();
            var owner = new Thread(() -> {
                try {
                    verify(client, 2, 10, 18, 26, 34);
                } catch (Throwable e) {
                    failure.set(e);
                }
            });
            owner.start();
            try {
                assertTrue(objects.overlap.await(3, TimeUnit.SECONDS));
                // The first four reads are still blocked. A separate query can claim the fifth.
                verify(client, 34);
                assertEquals(5, objects.data.get());
                owner.interrupt();
            } finally {
                objects.pause.countDown();
                owner.join();
            }
            assertTrue(String.valueOf(failure.get()), failure.get() instanceof IOException);
            assertEquals(0, objects.active.get());
            verify(client, 2, 10, 18, 26, 34);
        }
    }
}
