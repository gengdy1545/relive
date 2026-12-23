package org.relive;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.*;

public class PointDemandTest {
    @Rule public TemporaryFolder temporary = new TemporaryFolder();

    private static final class Data implements SortedRun.Input {
        final byte[] bytes;
        final AtomicInteger calls = new AtomicInteger();
        volatile long stall = -1;
        final CountDownLatch inside = new CountDownLatch(1), release = new CountDownLatch(1);

        Data(byte[] bytes) { this.bytes = bytes; }
        public long size() { return bytes.length; }
        public void close() {}
        public ByteBuffer read(int n, long pos) throws IOException {
            calls.incrementAndGet();
            if (pos == stall) {
                inside.countDown();
                try {
                    if (!release.await(5, TimeUnit.SECONDS)) throw new IOException("Test reader still blocked");
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException(e);
                }
            }
            return ByteBuffer.wrap(Arrays.copyOfRange(bytes, (int) pos, (int) pos + n));
        }
    }

    private Data fixture(boolean successor) throws IOException {
        var file = temporary.newFolder().toPath().resolve("fence.sst");
        var rows = List.of(new SortedRun.Row("10", 9, "55".repeat(16350)), new SortedRun.Row("10", 7, null),
                new SortedRun.Row(successor ? "10" : "20", 5, ""), new SortedRun.Row("30", 1, "00"));
        var it = rows.iterator();
        SortedRun.writeFile(file, () -> it.hasNext() ? it.next() : null, 4);
        return new Data(Files.readAllBytes(file));
    }

    private static SortedRun.Row find(SortedRun run, String key, long ts) throws IOException {
        var batch = run.new Points(ts, null);
        batch.add(key);
        SortedRun.resolve(List.of(batch), System.nanoTime() + TimeUnit.SECONDS.toNanos(3));
        return batch.result(key);
    }

    @Test public void predecessorCanHideOrRequireASuccessor() throws IOException {
        for (boolean successor : List.of(false, true)) {
            var data = fixture(successor);
            try (var run = new SortedRun(data, new ReadCache(1), UUID.randomUUID(), 262144)) {
                assertEquals(new SortedRun.Row("10", 7, null), find(run, "10", 8));
                assertEquals(2, data.calls.get());
                var older = successor ? new SortedRun.Row("10", 5, "") : null;
                assertEquals(older, find(run, "10", 6));
                assertEquals(successor ? 4 : 3, data.calls.get());
                assertEquals(older, find(run, "10", 5));
                assertEquals(successor ? 5 : 4, data.calls.get());
            }
        }
    }

    @Test public void retainsConditionalSuccessorEvenIfLoadingItsPredecessorEvictsIt() throws IOException {
        var data = fixture(true);
        try (var run = new SortedRun(data, new ReadCache(1024), UUID.randomUUID(), 0)) {
            assertEquals(5, find(run, "10", 5).ts());
            assertEquals(5, find(run, "10", 6).ts());
            assertEquals(3, data.calls.get()); // directory, successor, predecessor
        }
    }

    @Test public void residentAnswersMustBeCompleteAndNeverStartIo() throws IOException {
        var data = fixture(true);
        try (var run = new SortedRun(data, new ReadCache(100000), UUID.randomUUID(), 0)) {
            assertNull(run.new Points(8, null).resident("10"));
            assertEquals(1, data.calls.get());
            var deletion = find(run, "10", 8);
            assertEquals(new SortedRun.Row("10", 7, null), deletion);
            assertEquals(deletion, run.new Points(8, null).resident("10"));
            assertEquals(new SortedRun.Row("10", 9, "55".repeat(16350)),
                    run.new Points(Long.MAX_VALUE, null).resident("10"));
            // An exhausted resident predecessor is inconclusive even if its last row is a deletion.
            assertNull(run.new Points(6, null).resident("10"));
            assertEquals(2, data.calls.get());
            var empty = find(run, "10", 6);
            assertEquals(new SortedRun.Row("10", 5, ""), empty);
            assertEquals(empty, run.new Points(5, null).resident("10"));
            assertNull(run.new Points(4, null).resident("10"));
            assertEquals(3, data.calls.get());
        }
    }

    @Test public void keepResidentBlockAcrossOpeningTailEviction() throws IOException {
        var cache = new ReadCache(20000);
        var first = fixture(true);
        var path = temporary.newFolder().toPath().resolve("next.sst");
        var values = List.of(new SortedRun.Row("40", 1, "cc".repeat(16384))).iterator();
        SortedRun.writeFile(path, () -> values.hasNext() ? values.next() : null, 1);
        var second = new Data(Files.readAllBytes(path));
        var opening = new SortedRun.Opening();
        try (var a = new SortedRun(first, cache, UUID.randomUUID(), 0);
             var b = new SortedRun(second, cache, UUID.randomUUID(), 0, opening)) {
            var expected = find(a, "10", 8);
            var left = a.new Points(8, null);
            assertEquals(expected, left.resident("10"));
            var right = b.new Points(8, opening);
            right.add("40"); // The opening tail evicts the first block from the shared cache.
            assertNull(a.new Points(8, null).resident("10"));
            var duplicate = left.resident("10");
            if (duplicate == null) left.add("10");
            SortedRun.resolve(List.of(left, right), System.nanoTime() + TimeUnit.SECONDS.toNanos(2));
            assertEquals(expected, duplicate == null ? left.result("10") : duplicate);
            assertEquals("40", right.result("40").key());
            assertEquals(1, second.calls.get());
            assertEquals(2, first.calls.get()); // directory and original block only
        }
    }

    @Test public void sharedWaitTimesOutWithoutCancellingOrDuplicatingTheOwner() throws Exception {
        var data = fixture(true);
        try (var run = new SortedRun(data, new ReadCache(100000), UUID.randomUUID(), 0)) {
            data.stall = 0;
            var owner = CompletableFuture.supplyAsync(() -> {
                try { return find(run, "10", 8); }
                catch (IOException e) { throw new java.io.UncheckedIOException(e); }
            }, IoExecutor.POOL);
            try {
                assertTrue(data.inside.await(2, TimeUnit.SECONDS));
                var peer = run.new Points(8, null);
                peer.add("10");
                peer.add("30");
                var timeout = assertThrows(IOException.class, () -> SortedRun.resolve(List.of(peer),
                        System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(150)));
                assertTrue(timeout.getMessage().contains("query_max_ms"));
                assertFalse(owner.isDone());
                assertEquals(3, data.calls.get()); // peer completed its own block before the wait
            } finally {
                data.release.countDown();
            }
            assertEquals(7, owner.get(2, TimeUnit.SECONDS).ts());
            assertEquals(7, find(run, "10", 8).ts());
            assertEquals(3, data.calls.get());
        }
    }

    @Test public void corruptJoinedMemberFailsEveryClaimAndCanRetry() throws IOException {
        var data = fixture(true);
        try (var run = new SortedRun(data, new ReadCache(100000), UUID.randomUUID(), 0)) {
            var directory = ByteBuffer.wrap(data.bytes);
            int start = (int) directory.getLong(data.bytes.length - 24);
            int second = 8 + directory.getInt(start + 12) + 4;
            data.bytes[second + 5] ^= 1;
            var batch = run.new Points(8, null);
            batch.add("10");
            batch.add("30");
            assertThrows(IOException.class, () -> SortedRun.resolve(List.of(batch), System.nanoTime() + 1_000_000_000L));
            assertEquals(2, data.calls.get());
            data.bytes[second + 5] ^= 1;
            assertEquals(7, find(run, "10", 8).ts());
            assertEquals(1, find(run, "30", 8).ts());
            assertEquals(4, data.calls.get());
        }
    }

    @Test public void noSpareHelpersFallsBackToCaller() throws Exception {
        var started = new CountDownLatch(4);
        var release = new CountDownLatch(1);
        PointIO.Read stall = () -> {
            started.countDown();
            try {
                if (!release.await(4, TimeUnit.SECONDS)) throw new IOException("Blocked batch");
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException(e);
            }
        };
        var first = CompletableFuture.runAsync(() -> {
            try {
                PointIO.run(List.of(stall, stall, stall, stall), System.nanoTime() + TimeUnit.SECONDS.toNanos(5));
            } catch (IOException e) {
                throw new java.io.UncheckedIOException(e);
            }
        }, IoExecutor.POOL);
        try {
            assertTrue(started.await(2, TimeUnit.SECONDS));
            Thread caller = Thread.currentThread();
            var completed = new AtomicInteger();
            PointIO.Read inline = () -> {
                assertSame(caller, Thread.currentThread());
                completed.incrementAndGet();
            };
            PointIO.run(List.of(inline, inline), System.nanoTime() + TimeUnit.SECONDS.toNanos(1));
            assertEquals(2, completed.get());
        } finally {
            release.countDown();
            first.get(2, TimeUnit.SECONDS);
        }
    }

    @Test public void callerDrainsHelpersOnFailureOrInterruption() throws Exception {
        for (boolean interrupt : List.of(false, true)) {
            var helper = new CountDownLatch(1);
            var release = new CountDownLatch(1);
            var callerReady = new CountDownLatch(1);
            var observed = new AtomicReference<Throwable>();
            var finished = new AtomicBoolean();
            var status = new AtomicBoolean();
            var caller = new Thread(() -> {
                Thread owner = Thread.currentThread();
                PointIO.Read task = () -> {
                    try {
                        if (Thread.currentThread() == owner) {
                            assertTrue(helper.await(2, TimeUnit.SECONDS));
                            callerReady.countDown();
                            if (!interrupt) throw new IOException("failed caller");
                        } else {
                            helper.countDown();
                            assertTrue(release.await(4, TimeUnit.SECONDS));
                            finished.set(true);
                        }
                    } catch (InterruptedException e) { throw new IOException(e); }
                };
                try { PointIO.run(List.of(task, task), System.nanoTime() + TimeUnit.SECONDS.toNanos(6)); }
                catch (Throwable t) { observed.set(t); }
                status.set(Thread.currentThread().isInterrupted());
            });
            caller.start();
            try {
                assertTrue(callerReady.await(3, TimeUnit.SECONDS));
                if (interrupt) caller.interrupt();
                caller.join(50);
                assertTrue(caller.isAlive());
                assertFalse(finished.get());
            } finally { release.countDown(); }
            caller.join(2000);
            assertFalse(caller.isAlive());
            assertTrue(finished.get());
            assertTrue(observed.get() instanceof IOException);
            assertEquals(interrupt, status.get());
        }
    }

    @Test public void arbitraryHistoriesMatchAnIndependentSnapshotFloor() throws Exception {
        var random = new Random(4193);
        var history = new TreeMap<String, TreeMap<Long, SortedRun.Row>>();
        for (int i = 0; i < 100; i++) {
            String key = String.format("%04x", 2 * i);
            var versions = new TreeMap<Long, SortedRun.Row>();
            for (int j = 0; j < (i % 5 == 0 ? 600 : 4); j++) {
                long ts = j * 3L + i % 3;
                String value = j % 7 == 0 ? null : j % 3 == 0 ? "" : "de".repeat(i % 11 == 0 && j == 1 ? 65536 : 17);
                versions.put(ts, new SortedRun.Row(key, ts, value));
            }
            history.put(key, versions);
        }
        var path = temporary.newFolder().toPath().resolve("versions.sst");
        var rows = history.values().stream().flatMap(map -> map.descendingMap().values().stream()).iterator();
        SortedRun.writeFile(path, () -> rows.hasNext() ? rows.next() : null, history.size());
        var data = new Data(Files.readAllBytes(path));
        var opening = new SortedRun.Opening();
        try (var run = new SortedRun(data, new ReadCache(25000), UUID.randomUUID(), 262144, opening)) {
            for (int j = 0; j < 80; j++) {
                long ts = j == 0 ? Long.MAX_VALUE : j < 12 ? j - 1 : random.nextInt(1800);
                var batch = run.new Points(ts, j == 0 ? opening : null);
                String[] keys = new String[32];
                for (int i = 0; i < keys.length; i++) {
                    keys[i] = String.format("%04x", random.nextInt(201));
                    batch.add(keys[i]);
                }
                SortedRun.resolve(List.of(batch), System.nanoTime() + TimeUnit.SECONDS.toNanos(3));
                for (String k : keys) {
                    var expected = history.containsKey(k) ? history.get(k).floorEntry(ts) : null;
                    assertEquals(expected == null ? null : expected.getValue(), batch.result(k));
                }
            }
        }
    }
}
