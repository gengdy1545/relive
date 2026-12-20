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
}
