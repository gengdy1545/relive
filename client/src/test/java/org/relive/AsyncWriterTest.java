package org.relive;

import java.io.IOException;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import static org.junit.Assert.*;

public class AsyncWriterTest {
    @Rule public TemporaryFolder temp = new TemporaryFolder();
    private final MemoryMetaStore store = new MemoryMetaStore();
    private ReliveClientConfig config;

    @Before public void setup() throws IOException {
        var db = new ReliveClientConfig.Database("dynamodb", "unused", "ns",
                URI.create("http://127.0.0.1:1"), "us-east-1", null, null, null, 2000, 2);
        config = new ReliveClientConfig(temp.getRoot().toPath(), "test", List.of("a"), db, 12, 500,
                SegmentFormat.MAX_PAYLOAD_BYTES, ReliveClientConfig.DEFAULT_SEGMENT_BYTES,
                ReliveClientConfig.DEFAULT_SEGMENT_ROWS, 30000, 64 << 20, 256 * 1024, null,
                ReliveClientConfig.Maintenance.DEFAULTS);
        ReliveClient.initialize(config, store);
    }

    private static Protocol.Write write(int first, int count, long ts) {
        return new Protocol.Write(IntStream.range(first, first + count)
                .mapToObj(i -> new Protocol.Mutation("%08x".formatted(i), ts, "ab")).toList());
    }

    private static void await(CountDownLatch latch) throws IOException {
        try {
            if (!latch.await(5, TimeUnit.SECONDS)) throw new IOException("Force latch timeout");
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            throw new IOException(error);
        }
    }

    @Test public void invalidPoolsAndConflictsAreRejectedBeforeAdmission() throws Exception {
        try (var a = ReliveClient.openExisting(config, store);
             var reader = ReliveClient.openExisting(config, store, true)) {
            assertThrows(IllegalArgumentException.class, () -> new AsyncWriter(List.of(a, a), "a", 8));
            assertThrows(IllegalArgumentException.class, () -> new AsyncWriter(List.of(a), "a", 0));
            assertThrows(IllegalArgumentException.class, () -> new AsyncWriter(List.of(a), "a", 65));
            assertThrows(IllegalArgumentException.class, () -> new AsyncWriter(List.of(a), "b", 8));
            assertThrows(IOException.class, () -> new AsyncWriter(List.of(a, reader), "a", 8));
            try (var queue = new AsyncWriter(List.of(a), "a", 8)) {
                var conflict = new Protocol.Write(List.of(new Protocol.Mutation("ab", 3, null),
                        new Protocol.Mutation("ab", 3, "ff")));
                assertThrows(ReliveClient.Conflict.class, () -> queue.submit(conflict));
                assertEquals(0, a.stats().writes());
            }
        }
        // Minimum legal maxRecordBytes (64 KiB) must still accept the 3-arg default combineBytes (64 KiB).
        var minRecord = new ReliveClientConfig(temp.newFolder("min-rec").toPath(), "testmin", List.of("a"),
                config.metastore(), 12, 500, 64 * 1024, ReliveClientConfig.DEFAULT_SEGMENT_BYTES,
                ReliveClientConfig.DEFAULT_SEGMENT_ROWS, 30000, 64 << 20, 256 * 1024, null,
                ReliveClientConfig.Maintenance.DEFAULTS);
        ReliveClient.initialize(minRecord, store);
        try (var minClient = ReliveClient.openExisting(minRecord, store);
             var minQueue = new AsyncWriter(List.of(minClient), "a", 8)) {
            assertNotNull(minQueue);
        }
    }

    @Test(timeout = 25000) public void separateWritersShareWorkButSerializeRepeatedKeys() throws Exception {
        try (var a = ReliveClient.openExisting(config, store);
             var b = ReliveClient.openExisting(config, store);
             var reader = ReliveClient.openExisting(config, store, true)) {
            a.write("a", write(0, 1, 1));
            b.write("a", write(1, 1, 1));
            var entered = new CountDownLatch(1);
            var release = new CountDownLatch(1);
            var forces = new AtomicInteger();
            ForceChannel.Action gate = () -> {
                if (forces.incrementAndGet() == 1) {
                    entered.countDown();
                    await(release);
                }
            };
            ForceChannel.beforeForce(a, "a", gate);
            ForceChannel.beforeForce(b, "a", gate);
            var queue = new AsyncWriter(List.of(a, b), "a", 8);
            var first = queue.submit(write(2, 2, 2)).toCompletableFuture();
            try (queue) {
                try {
                    await(entered);
                    assertEquals(1, queue.submit(write(4, 1, 2)).toCompletableFuture().get(3, TimeUnit.SECONDS).rows());
                    var delete = queue.submit(new Protocol.Write(List.of(new Protocol.Mutation("00000003", 3, null))));
                    var second = delete.toCompletableFuture();
                    var ordered = second.thenApply(ack -> first.isDone());
                    assertFalse(first.isDone());
                    assertFalse(second.isDone());
                    release.countDown();
                    assertTrue(ordered.get(3, TimeUnit.SECONDS));
                    assertEquals(2, first.get().rows());
                } finally { release.countDown(); }
            }
            assertEquals(3, forces.get());
            assertThrows(IOException.class, () -> queue.submit(write(5, 1, 4)));
            assertEquals(List.of("00000002", "00000003", "00000004"), keys(reader, 2));
            assertEquals(List.of("00000002", "00000004"), keys(reader, 3));
        }
    }

    private static List<String> keys(ReliveClient reader, long time) throws IOException {
        var keys = new ArrayList<String>();
        var scan = new Protocol.Scan("00000002", true, null, false, false, 0);
        reader.stream("a", new Protocol.Read(time, List.of(scan)), new ReliveClient.ReadSink() {
            public void begin(long ts, int count) {}
            public void entry(int scanIndex, Protocol.Entry e) { keys.add(e.key()); }
        });
        return keys;
    }

    @Test(timeout = 25000) public void combinesWholeRequestsAndDrainsBeforeClose() throws Exception {
        try (var a = ReliveClient.openExisting(config, store)) {
            a.write("a", write(0, 1, 1));
            var release = new CountDownLatch(1);
            var entered = new CountDownLatch(1);
            ForceChannel.beforeForce(a, "a", () -> { entered.countDown(); await(release); });
            var calls = new ArrayList<CompletionStage<Protocol.Ack>>();
            try (var queue = new AsyncWriter(List.of(a), "a", 8)) {
                try {
                    calls.add(queue.submit(write(1, 1, 1)));
                    await(entered);
                    calls.add(queue.submit(write(2, 5, 1)));
                    calls.add(queue.submit(write(7, 3, 1)));
                    calls.add(queue.submit(write(10, 9, 1)));
                    for (int i : List.of(19, 20))
                        calls.add(queue.submit(new Protocol.Write(List.of(
                                new Protocol.Mutation("%08x".formatted(i), 1, "ab".repeat(32768))))));
                    assertTrue(calls.stream().noneMatch(f -> f.toCompletableFuture().isDone()));
                } finally { release.countDown(); }
            }
            assertEquals(List.of(1, 5, 3, 9, 1, 1),
                    calls.stream().map(f -> f.toCompletableFuture().join().rows()).toList());
            assertEquals(6, a.stats().writes()); // warmup, first, 5+3, 9 and two byte-limited requests
            assertEquals(21, a.stats().writtenRows());
        }
    }

    @Test(timeout = 25000) public void cancellationCannotFreeCapacityOrSkipAnAcceptedWrite() throws Exception {
        try (var a = ReliveClient.openExisting(config, store)) {
            a.write("a", write(0, 1, 1));
            var entered = new CountDownLatch(1);
            var release = new CountDownLatch(1);
            ForceChannel.beforeForce(a, "a", () -> { entered.countDown(); await(release); });
            var caller = Executors.newSingleThreadExecutor();
            try (var queue = new AsyncWriter(List.of(a), "a", 8)) {
                try {
                    var request = queue.submit(write(1, 65, 1));
                    await(entered);
                    assertTrue(request.toCompletableFuture().cancel(false));
                    var started = new CountDownLatch(1);
                    var blocked = caller.submit(() -> {
                        started.countDown();
                        return queue.submit(write(66, 1, 1));
                    });
                    await(started);
                    assertThrows(TimeoutException.class, () -> blocked.get(100, TimeUnit.MILLISECONDS));
                    release.countDown();
                    assertEquals(65, request.toCompletableFuture().get(3, TimeUnit.SECONDS).rows());
                    assertEquals(1, blocked.get(3, TimeUnit.SECONDS).toCompletableFuture().join().rows());
                } finally {
                    release.countDown();
                    caller.shutdownNow();
                }
            }
            assertEquals(3, a.stats().writes());
            assertEquals(67, a.stats().writtenRows());
        }
    }

    @Test(timeout = 25000) public void failedForceStopsUnsentRequestsAndWakesAdmission() throws Exception {
        try (var a = ReliveClient.openExisting(config, store)) {
            a.write("a", write(0, 1, 1));
            var entered = new CountDownLatch(1);
            var release = new CountDownLatch(1);
            var forces = new AtomicInteger();
            ForceChannel.beforeForce(a, "a", () -> {
                forces.incrementAndGet();
                entered.countDown();
                await(release);
                throw new IOException("Injected force failure");
            });
            var queue = new AsyncWriter(List.of(a), "a", 8);
            var first = queue.submit(write(1, 1, 1)).toCompletableFuture();
            var caller = Executors.newSingleThreadExecutor();
            try {
                await(entered);
                var waiting = queue.submit(write(2, 63, 1)).toCompletableFuture();
                var started = new CountDownLatch(1);
                var blocked = caller.submit(() -> { started.countDown(); return queue.submit(write(65, 1, 1)); });
                await(started);
                assertThrows(TimeoutException.class, () -> blocked.get(100, TimeUnit.MILLISECONDS));
                release.countDown();
                for (var result : List.<Future<?>>of(first, waiting, blocked)) {
                    var error = assertThrows(ExecutionException.class, () -> result.get(3, TimeUnit.SECONDS));
                    assertTrue(error.getCause() instanceof IOException);
                }
                assertThrows(IOException.class, () -> queue.submit(write(66, 1, 1)));
            } finally {
                release.countDown();
                caller.shutdownNow();
                assertThrows(IOException.class, queue::close);
            }
            assertEquals(1, forces.get());
            assertEquals(1, a.stats().writes());
        }
    }

    @Test(timeout = 25000) public void skipBusyKeysBypassesBlockedHeadWhilePreservingTransitivePerKeyOrder() throws Exception {
        try (var a = ReliveClient.openExisting(config, store);
             var b = ReliveClient.openExisting(config, store);
             var reader = ReliveClient.openExisting(config, store, true)) {
            a.write("a", write(0, 1, 1));
            b.write("a", write(1, 1, 1));
            var entered = new CountDownLatch(1);
            var release = new CountDownLatch(1);
            var forces = new AtomicInteger();
            ForceChannel.Action gate = () -> {
                if (forces.incrementAndGet() == 1) {
                    entered.countDown();
                    await(release);
                }
            };
            ForceChannel.beforeForce(a, "a", gate);
            ForceChannel.beforeForce(b, "a", gate);

            // Key "0000000a" is held in flight on one writer; the other writer remains free.
            try (var queue = new AsyncWriter(List.of(a, b), "a", 8, 512, 256 * 1024, true)) {
                var r0 = queue.submit(new Protocol.Write(List.of(new Protocol.Mutation("0000000a", 1, "aa")))).toCompletableFuture();
                try {
                    await(entered);
                    // R1(A), R2(A,B), R3(B,C), R4(C) are transitively blocked behind A;
                    // R5(D) and R7(E) are independent and must bypass the blocked head immediately.
                    var r1 = queue.submit(new Protocol.Write(List.of(new Protocol.Mutation("0000000a", 2, "a2")))).toCompletableFuture();
                    var r2 = queue.submit(new Protocol.Write(List.of(
                            new Protocol.Mutation("0000000a", 3, "a3"),
                            new Protocol.Mutation("0000000b", 3, "b3")))).toCompletableFuture();
                    var r3 = queue.submit(new Protocol.Write(List.of(
                            new Protocol.Mutation("0000000b", 4, "b4"),
                            new Protocol.Mutation("0000000c", 4, "c4")))).toCompletableFuture();
                    var r4 = queue.submit(new Protocol.Write(List.of(new Protocol.Mutation("0000000c", 5, "c5")))).toCompletableFuture();
                    var r5 = queue.submit(new Protocol.Write(List.of(new Protocol.Mutation("0000000d", 6, "d6")))).toCompletableFuture();
                    var r7 = queue.submit(new Protocol.Write(List.of(new Protocol.Mutation("0000000e", 7, "e7")))).toCompletableFuture();

                    // Independent writes finish while writer holding key A is still stalled in force.
                    assertEquals(1, r5.get(3, TimeUnit.SECONDS).rows());
                    assertEquals(1, r7.get(3, TimeUnit.SECONDS).rows());
                    assertFalse("r0 still in force", r0.isDone());
                    assertFalse("r1 blocked on A", r1.isDone());
                    assertFalse("r2 blocked on A", r2.isDone());
                    assertFalse("r3 transitively blocked on B from r2", r3.isDone());
                    assertFalse("r4 transitively blocked on C from r3", r4.isDone());

                    release.countDown();
                    assertEquals(1, r0.get(3, TimeUnit.SECONDS).rows());
                    assertEquals(1, r1.get(3, TimeUnit.SECONDS).rows());
                    assertEquals(2, r2.get(3, TimeUnit.SECONDS).rows());
                    assertEquals(2, r3.get(3, TimeUnit.SECONDS).rows());
                    assertEquals(1, r4.get(3, TimeUnit.SECONDS).rows());
                } finally {
                    release.countDown();
                }
            }
            assertEquals("aa", reader.readVersion("a", "0000000a", 1).value());
            assertEquals("a2", reader.readVersion("a", "0000000a", 2).value());
            assertEquals("a3", reader.readVersion("a", "0000000a", 3).value());
            assertEquals("b3", reader.readVersion("a", "0000000b", 3).value());
            assertEquals("b4", reader.readVersion("a", "0000000b", 4).value());
            assertEquals("c4", reader.readVersion("a", "0000000c", 4).value());
            assertEquals("c5", reader.readVersion("a", "0000000c", 5).value());
            assertEquals("d6", reader.readVersion("a", "0000000d", 6).value());
            assertEquals("e7", reader.readVersion("a", "0000000e", 7).value());
        }
    }

    @Test(timeout = 25000) public void decoupledQueueCapacityAllowsLargeBurstAndSlowForceIsolation() throws Exception {
        try (var a = ReliveClient.openExisting(config, store);
             var b = ReliveClient.openExisting(config, store)) {
            a.write("a", write(0, 1, 1));
            b.write("a", write(1, 1, 1));
            var entered = new CountDownLatch(1);
            var release = new CountDownLatch(1);
            var forces = new AtomicInteger();
            ForceChannel.Action gate = () -> {
                if (forces.incrementAndGet() == 1) {
                    entered.countDown();
                    await(release);
                }
            };
            ForceChannel.beforeForce(a, "a", gate);
            ForceChannel.beforeForce(b, "a", gate);

            try (var queue = new AsyncWriter(List.of(a, b), "a", 32, 512, 256 * 1024, true)) {
                assertEquals(32, queue.maxBatchRows());
                assertEquals(512, queue.queueRowLimit());
                assertEquals(256 * 1024, queue.combineBytes());
                assertTrue(queue.skipBusyKeys());
                // First writer stalls on a 100-row HyBench-scale write (> old CAPACITY=64).
                var slow = queue.submit(write(10, 100, 2)).toCompletableFuture();
                try {
                    await(entered);
                    // Another 100-row write + 15 independent singletons must admit & finish without draining slow.
                    var secondLarge = queue.submit(write(200, 100, 2)).toCompletableFuture();
                    var followers = new ArrayList<CompletableFuture<Protocol.Ack>>();
                    for (int i = 0; i < 15; i++) followers.add(queue.submit(write(400 + i, 1, 2)).toCompletableFuture());
                    assertEquals(100, secondLarge.get(3, TimeUnit.SECONDS).rows());
                    for (var f : followers) assertEquals(1, f.get(3, TimeUnit.SECONDS).rows());
                    assertFalse("Slow writer still isolated in force", slow.isDone());
                    release.countDown();
                    assertEquals(100, slow.get(3, TimeUnit.SECONDS).rows());
                } finally {
                    release.countDown();
                }
            }
        }
    }

    @Test(timeout = 25000) public void failedForceWhileSkippingFailsQueuedRequestsCleanly() throws Exception {
        try (var a = ReliveClient.openExisting(config, store);
             var b = ReliveClient.openExisting(config, store)) {
            a.write("a", write(0, 1, 1));
            b.write("a", write(1, 1, 1));
            var entered = new CountDownLatch(1);
            var release = new CountDownLatch(1);
            var forces = new AtomicInteger();
            ForceChannel.Action gate = () -> {
                if (forces.incrementAndGet() == 1) {
                    entered.countDown();
                    await(release);
                    throw new IOException("Injected force error during skip");
                }
            };
            ForceChannel.beforeForce(a, "a", gate);
            ForceChannel.beforeForce(b, "a", gate);

            var queue = new AsyncWriter(List.of(a, b), "a", 8, 512, 256 * 1024, true);
            var first = queue.submit(new Protocol.Write(List.of(new Protocol.Mutation("00000010", 1, "aa")))).toCompletableFuture();
            try {
                await(entered);
                var blocked = queue.submit(new Protocol.Write(List.of(new Protocol.Mutation("00000010", 2, "bb")))).toCompletableFuture();
                release.countDown();
                assertTrue(assertThrows(ExecutionException.class, () -> first.get(3, TimeUnit.SECONDS)).getCause() instanceof IOException);
                assertTrue(assertThrows(ExecutionException.class, () -> blocked.get(3, TimeUnit.SECONDS)).getCause() instanceof IOException);
            } finally {
                release.countDown();
                assertThrows(IOException.class, queue::close);
            }
        }
    }

    @Test(timeout = 25000) public void skipBusyKeysCoalescesSameKeyDistinctTimestampsIntoOneForce() throws Exception {
        try (var a = ReliveClient.openExisting(config, store);
             var reader = ReliveClient.openExisting(config, store, true)) {
            a.write("a", write(0, 1, 1));
            var entered = new CountDownLatch(1);
            var release = new CountDownLatch(1);
            var forces = new AtomicInteger();
            ForceChannel.beforeForce(a, "a", () -> {
                if (forces.incrementAndGet() == 1) {
                    entered.countDown();
                    await(release);
                }
            });
            try (var queue = new AsyncWriter(List.of(a), "a", 32, 512, 256 * 1024, true)) {
                var r0 = queue.submit(new Protocol.Write(List.of(new Protocol.Mutation("00000099", 1, "aa")))).toCompletableFuture();
                try {
                    await(entered);
                    // Queue 5 writes to the same hot key at distinct timestamps (including a tombstone and multi-key write).
                    var r1 = queue.submit(new Protocol.Write(List.of(new Protocol.Mutation("000000aa", 10, "a1")))).toCompletableFuture();
                    var r2 = queue.submit(new Protocol.Write(List.of(new Protocol.Mutation("000000aa", 11, "a2")))).toCompletableFuture();
                    var r3 = queue.submit(new Protocol.Write(List.of(
                            new Protocol.Mutation("000000aa", 12, null),
                            new Protocol.Mutation("000000bb", 12, "b1")))).toCompletableFuture();
                    var r4 = queue.submit(new Protocol.Write(List.of(new Protocol.Mutation("000000aa", 13, "a4")))).toCompletableFuture();
                    var r5 = queue.submit(new Protocol.Write(List.of(new Protocol.Mutation("000000aa", 14, "a5")))).toCompletableFuture();
                    var ordered = r5.thenApply(ack -> r1.isDone() && r2.isDone() && r3.isDone() && r4.isDone());
                    release.countDown();
                    assertEquals(1, r0.get(3, TimeUnit.SECONDS).rows());
                    assertEquals(1, r5.get(3, TimeUnit.SECONDS).rows());
                    assertTrue("Coalesced batch must still fire ACKs in admission order", ordered.get(3, TimeUnit.SECONDS));
                } finally {
                    release.countDown();
                }
            }
            // Only 2 forces total: r0 + one coalesced batch for all 5 hot-key requests!
            assertEquals(2, forces.get());
            assertEquals("a1", reader.readVersion("a", "000000aa", 10).value());
            assertEquals("a2", reader.readVersion("a", "000000aa", 11).value());
            var tomb = reader.readVersion("a", "000000aa", 12);
            assertNotNull(tomb);
            assertEquals(12L, tomb.ts());
            assertNull(tomb.value());
            assertEquals("b1", reader.readVersion("a", "000000bb", 12).value());
            assertEquals("a4", reader.readVersion("a", "000000aa", 13).value());
            assertEquals("a5", reader.readVersion("a", "000000aa", 14).value());
        }
    }

    @Test(timeout = 25000) public void skipBusyKeysSeparatesIdenticalKeyTimestampVersionsAndPreservesOrder() throws Exception {
        try (var a = ReliveClient.openExisting(config, store);
             var reader = ReliveClient.openExisting(config, store, true)) {
            a.write("a", write(0, 1, 1));
            var entered = new CountDownLatch(1);
            var release = new CountDownLatch(1);
            var forces = new AtomicInteger();
            ForceChannel.beforeForce(a, "a", () -> {
                if (forces.incrementAndGet() == 1) {
                    entered.countDown();
                    await(release);
                }
            });
            try (var queue = new AsyncWriter(List.of(a), "a", 32, 512, 256 * 1024, true)) {
                var r0 = queue.submit(new Protocol.Write(List.of(new Protocol.Mutation("00000099", 1, "aa")))).toCompletableFuture();
                try {
                    await(entered);
                    // r1 and r2 share the exact same (key, ts); r2 must NOT coalesce into r1's batch
                    // (avoiding cross-request Conflict failure) and r3 (same key, ts=21) must NOT jump ahead of r2.
                    var r1 = queue.submit(new Protocol.Write(List.of(new Protocol.Mutation("000000cc", 20, "c1")))).toCompletableFuture();
                    var r2 = queue.submit(new Protocol.Write(List.of(new Protocol.Mutation("000000cc", 20, "c1")))).toCompletableFuture();
                    var r3 = queue.submit(new Protocol.Write(List.of(new Protocol.Mutation("000000cc", 21, "c2")))).toCompletableFuture();
                    var r4 = queue.submit(new Protocol.Write(List.of(new Protocol.Mutation("000000dd", 20, "d1")))).toCompletableFuture();
                    release.countDown();
                    assertEquals(1, r0.get(3, TimeUnit.SECONDS).rows());
                    assertEquals(1, r1.get(3, TimeUnit.SECONDS).rows());
                    assertEquals(1, r2.get(3, TimeUnit.SECONDS).rows());
                    assertEquals(1, r3.get(3, TimeUnit.SECONDS).rows());
                    assertEquals(1, r4.get(3, TimeUnit.SECONDS).rows());
                } finally {
                    release.countDown();
                }
            }
            // Batch 1: r0; Batch 2: r1 + r4 (independent dd bypasses skipped r2/r3); Batch 3: r2 + r3 (distinct ts 20 & 21!).
            assertEquals(3, forces.get());
            assertEquals("c1", reader.readVersion("a", "000000cc", 20).value());
            assertEquals("c2", reader.readVersion("a", "000000cc", 21).value());
            assertEquals("d1", reader.readVersion("a", "000000dd", 20).value());
        }
    }
}
