package org.relive;

import org.relive.TestStores.Results;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.relive.Protocol.*;
import static org.relive.TestStores.collect;
import static org.relive.TestStores.writeAndWait;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.*;
import static org.relive.IndexStoreTest.*;

public class ConcurrencyTest {
    @Rule public TemporaryFolder temporary = new TemporaryFolder();

    @Test(timeout = 15000) public void lockTimeoutDoesNotPoisonUnmodifiedStore() throws Exception {
        var path = temporary.newFolder().toPath();
        try (var store = TestStores.open(path);
             var file = java.nio.channels.FileChannel.open(path.resolve("publish.lock"),
                     java.nio.file.StandardOpenOption.WRITE)) {
            writeAndWait(store, write(put("01", 10, "aa")));
            byte[] before = java.nio.file.Files.readAllBytes(path.resolve("journal"));
            try (var held = file.lock()) {
                var error = assertThrows(java.io.IOException.class, store::stats);
                assertTrue(error.getMessage().contains("Publication lock timed out"));
                assertTrue(error.getMessage().contains("shared file lock unavailable"));
                assertArrayEquals(before, java.nio.file.Files.readAllBytes(path.resolve("journal")));
            }
            writeAndWait(store, write(put("01", 20, "bb")));
            assertEquals(List.of(new Entry("01", 10, "aa")), collect(store, read(15, all())).scans().get(0));
            assertEquals(List.of(new Entry("01", 20, "bb")), collect(store, read(25, all())).scans().get(0));
        }
    }

    @Test(timeout = 15000) public void localTimeoutRecordsOwnerBeforeItCanDisappear() throws Exception {
        var workers = Executors.newSingleThreadExecutor();
        try (var store = TestStores.open(temporary.newFolder().toPath())) {
            var field = IndexStore.class.getDeclaredField("localLock");
            field.setAccessible(true);
            var lock = (java.util.concurrent.locks.ReentrantLock) field.get(store);
            String owner = Thread.currentThread().getName();
            lock.lock();
            try {
                var failed = workers.submit(() -> assertThrows(java.io.IOException.class, store::stats));
                String message = failed.get(10, TimeUnit.SECONDS).getMessage();
                assertTrue(message, message.contains("local owner snapshot: " + owner));
                assertTrue(message, message.contains("operation_hold_ms=unknown"));
                assertTrue(message, message.contains("ConcurrencyTest.localTimeoutRecordsOwnerBeforeItCanDisappear"));
            } finally { lock.unlock(); }
            writeAndWait(store, write(put("01", 10, "aa")));
            assertEquals(List.of(new Entry("01", 10, "aa")), collect(store, read(10, all())).scans().get(0));
        } finally { workers.shutdownNow(); }
    }

    @Test(timeout = 15000) public void timeoutReportsTheActiveIndexOperationDuration() throws Exception {
        var entered = new java.util.concurrent.CountDownLatch(1);
        var release = new java.util.concurrent.CountDownLatch(1);
        var path = temporary.newFolder().toPath();
        try (var store = TestStores.open(path);
             var file = java.nio.channels.FileChannel.open(path.resolve("publish.lock"), java.nio.file.StandardOpenOption.WRITE)) {
            CompletableFuture<Void> acknowledged;
            try (var held = file.lock()) {
                acknowledged = store.writeAsync(write(put("01", 10, "aa")))
                        .thenRun(() -> { entered.countDown(); await(release); });
            }
            try {
                assertTrue(entered.await(2, TimeUnit.SECONDS));
                var error = assertThrows(java.io.IOException.class, store::stats);
                assertTrue(error.getMessage(), error.getMessage().contains("local owner snapshot: relive-writer"));
                var duration = java.util.regex.Pattern.compile("operation_hold_ms=(\\d+)").matcher(error.getMessage());
                assertTrue(error.getMessage(), duration.find());
                assertTrue(Long.parseLong(duration.group(1)) >= 4900);
            } finally { release.countDown(); }
            acknowledged.get(2, TimeUnit.SECONDS);
            assertEquals(List.of(new Entry("01", 10, "aa")), collect(store, read(10, all())).scans().get(0));
        }
    }

    @Test(timeout = 20000) public void frozenFileWaitsThroughPublicationContention() throws Exception {
        var path = temporary.newFolder().toPath();
        var atAck = new java.util.concurrent.CountDownLatch(1);
        var finishAck = new java.util.concurrent.CountDownLatch(1);
        var holding = new java.util.concurrent.CountDownLatch(1);
        var release = new java.util.concurrent.CountDownLatch(1);
        var inspect = new java.util.concurrent.CountDownLatch(1);
        var observed = new CompletableFuture<IndexStore.Stats>();
        Thread blocker = null;
        try (var store = TestStores.open(path, 1024);
             var file = java.nio.channels.FileChannel.open(path.resolve("publish.lock"),
                     java.nio.file.StandardOpenOption.WRITE)) {
            try {
                var field = IndexStore.class.getDeclaredField("localLock");
                field.setAccessible(true);
                var lock = (java.util.concurrent.locks.ReentrantLock) field.get(store);
                CompletableFuture<Void> acknowledged;
                try (var held = file.lock()) {
                    acknowledged = store.writeAsync(write(put("01", 10, "aa"), put("02", 10, "bb"),
                            put("03", 10, "cc"), put("04", 10, "dd"), put("05", 10, "ee"), put("06", 10, "ff")))
                            .thenRun(() -> { atAck.countDown(); await(finishAck); });
                }
                assertTrue(atAck.await(2, TimeUnit.SECONDS));
                blocker = new Thread(() -> {
                    lock.lock();
                    try {
                        holding.countDown(); await(inspect);
                        observed.complete(store.stats()); await(release);
                    } catch (Exception error) { observed.completeExceptionally(error); }
                    finally { lock.unlock(); }
                });
                blocker.start();
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
                while (!lock.hasQueuedThread(blocker) && System.nanoTime() < deadline) Thread.sleep(1);
                assertTrue(lock.hasQueuedThread(blocker));
                finishAck.countDown();
                assertTrue(holding.await(2, TimeUnit.SECONDS));
                deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
                boolean waiting = false;
                while (!waiting && System.nanoTime() < deadline) {
                    waiting = Thread.getAllStackTraces().entrySet().stream()
                            .anyMatch(e -> e.getKey().getName().equals("relive-flusher")
                                    && java.util.Arrays.stream(e.getValue()).anyMatch(f ->
                                    f.getClassName().equals(IndexStore.class.getName()) && f.getMethodName().equals("lock")));
                    if (!waiting) Thread.sleep(1);
                }
                assertTrue("flusher must be waiting to publish its completed file", waiting);
                Thread.sleep(5250);
                inspect.countDown();
                var busy = observed.get(2, TimeUnit.SECONDS);
                assertTrue(busy.backgroundFlushing());
                assertEquals(1, busy.frozenMemtables());
                assertEquals(0, busy.levelZeroRuns());
                release.countDown();
                blocker.join(2000);
                acknowledged.get(2, TimeUnit.SECONDS);
                deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
                while (store.stats().frozenMemtables() != 0 && System.nanoTime() < deadline) Thread.sleep(1);
                assertEquals(0, store.stats().frozenMemtables());
                assertEquals(1, store.stats().runCount());
                assertEquals(List.of(new Entry("01", 10, "aa"), new Entry("02", 10, "bb"),
                        new Entry("03", 10, "cc"), new Entry("04", 10, "dd"), new Entry("05", 10, "ee"),
                        new Entry("06", 10, "ff")),
                        collect(store, read(10, all())).scans().get(0));
            } finally {
                finishAck.countDown(); inspect.countDown(); release.countDown();
                if (blocker != null) blocker.join(2000);
            }
        }
    }

    private static void await(java.util.concurrent.CountDownLatch latch) {
        try { if (!latch.await(10, TimeUnit.SECONDS)) throw new AssertionError("Test gate timed out"); }
        catch (InterruptedException error) { Thread.currentThread().interrupt(); throw new AssertionError(error); }
    }

    @Test(timeout = 15000) public void queuedReadsShareCatchupButLaterReadsObserveRemoteAcks() throws Exception {
        var path = temporary.newFolder().toPath();
        var readers = Executors.newFixedThreadPool(3);
        var release = new java.util.concurrent.CountDownLatch(1);
        var holding = new CompletableFuture<Void>();
        var blockerFailure = new java.util.concurrent.atomic.AtomicReference<Throwable>();
        Thread blocker = null;
        try (var store = TestStores.open(path);
             var file = java.nio.channels.FileChannel.open(path.resolve("publish.lock"), java.nio.file.StandardOpenOption.WRITE)) {
            writeAndWait(store, write(put("01", 20, "bb"), delete("01", 30), put("01", 10, "aa")));
            // An unreplayed remote frame keeps these readers off the replayed-length fast path.
            try (var remote = TestStores.open(path)) { writeAndWait(remote, write(put("02", 50, "ee"))); }
            var field = IndexStore.class.getDeclaredField("localLock");
            field.setAccessible(true);
            var lock = (java.util.concurrent.locks.ReentrantLock) field.get(store);
            var firstThread = new java.util.concurrent.atomic.AtomicReference<Thread>();
            java.util.concurrent.Future<Results> first, second, third;
            try {
                try (var held = file.lock()) {
                    first = readers.submit(() -> { firstThread.set(Thread.currentThread()); return collect(store, read(15, all())); });
                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
                    while ((firstThread.get() == null || java.util.Arrays.stream(firstThread.get().getStackTrace())
                            .noneMatch(f -> f.getMethodName().equals("acquireFileLock"))) && System.nanoTime() < deadline) Thread.sleep(1);
                    assertNotNull(firstThread.get());
                    assertTrue(java.util.Arrays.stream(firstThread.get().getStackTrace())
                            .anyMatch(f -> f.getMethodName().equals("acquireFileLock")));
                    blocker = new Thread(() -> {
                        try {
                            java.nio.channels.FileLock heldAgain;
                            lock.lock();
                            try { heldAgain = file.lock(); }
                            finally { lock.unlock(); }
                            try (heldAgain) { holding.complete(null); await(release); }
                        } catch (Throwable error) { blockerFailure.set(error); holding.completeExceptionally(error); }
                    });
                    blocker.start();
                    deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
                    while (!lock.hasQueuedThread(blocker) && System.nanoTime() < deadline) Thread.sleep(1);
                    assertTrue(lock.hasQueuedThread(blocker));
                    second = readers.submit(() -> collect(store, read(25, all())));
                    third = readers.submit(() -> collect(store, read(35, all())));
                    deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
                    while (lock.getQueueLength() < 3 && System.nanoTime() < deadline) Thread.sleep(1);
                    assertEquals(3, lock.getQueueLength());
                }
                // A publisher arriving after the shared catch-up cannot hold up already-admitted reads.
                holding.get(2, TimeUnit.SECONDS);
                assertEquals(List.of(new Entry("01", 10, "aa")), first.get(2, TimeUnit.SECONDS).scans().get(0));
                assertEquals(List.of(new Entry("01", 20, "bb")), second.get(2, TimeUnit.SECONDS).scans().get(0));
                assertEquals(List.of(), third.get(2, TimeUnit.SECONDS).scans().get(0));
            } finally {
                release.countDown();
                if (blocker != null) blocker.join(2000);
            }
            assertNull(blockerFailure.get());
            try (var remote = TestStores.open(path)) {
                writeAndWait(remote, write(put("01", 40, "cc")));
                assertEquals(List.of(new Entry("01", 40, "cc")), collect(store, read(45, all())).scans().get(0));
                assertEquals(List.of(new Entry("01", 10, "aa")), collect(store, read(15, all())).scans().get(0));
            }
        } finally { readers.shutdownNow(); }
    }

    @Test(timeout = 15000) public void metadataRefreshInvalidatesCatchUpSharedByQueuedReaders() throws Exception {
        var path = temporary.newFolder().toPath();
        var workers = Executors.newFixedThreadPool(3);
        try (var store = TestStores.open(path);
             var file = java.nio.channels.FileChannel.open(path.resolve("publish.lock"), java.nio.file.StandardOpenOption.WRITE)) {
            writeAndWait(store, write(put("01", 10, "aa")));
            long checkpoint = java.nio.file.Files.size(path.resolve("journal"));
            long logical = store.stats().logicalMutationBytes();
            writeAndWait(store, write(put("01", 20, "bb")));
            // An unreplayed remote frame keeps these readers off the replayed-length fast path.
            try (var remote = TestStores.open(path)) { writeAndWait(remote, write(put("02", 50, "ee"))); }
            var rows = List.of(new SortedRun.Row("01", 10, "aa")).iterator();
            var run = SortedRun.write(path.resolve(java.util.UUID.randomUUID() + ".sst"),
                    () -> rows.hasNext() ? rows.next() : null, 1, 0);
            var field = IndexStore.class.getDeclaredField("localLock"); field.setAccessible(true);
            var lock = (java.util.concurrent.locks.ReentrantLock) field.get(store);
            var maintenance = IndexStore.class.getDeclaredMethod("pickNow"); maintenance.setAccessible(true);
            var firstThread = new java.util.concurrent.atomic.AtomicReference<Thread>();
            java.util.concurrent.Future<Results> first, second;
            java.util.concurrent.Future<?> between;
            try (var held = file.lock()) {
                first = workers.submit(() -> { firstThread.set(Thread.currentThread()); return collect(store, read(25, all())); });
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
                while ((firstThread.get() == null || java.util.Arrays.stream(firstThread.get().getStackTrace())
                        .noneMatch(f -> f.getMethodName().equals("acquireFileLock"))) && System.nanoTime() < deadline) Thread.sleep(1);
                assertNotNull(firstThread.get());
                assertTrue(java.util.Arrays.stream(firstThread.get().getStackTrace())
                        .anyMatch(f -> f.getMethodName().equals("acquireFileLock")));
                between = workers.submit(() -> {
                    lock.lock();
                    try {
                        // A completed prefix flush can be published after later journal writes were acknowledged.
                        try (var published = file.lock()) {
                            try (var metadata = new Metadata(path)) {
                                metadata.saveLayout(new Layout(1, checkpoint, logical, run.bytes(), 0, 0, List.of(run)));
                            }
                        }
                        maintenance.invoke(store);
                        return null;
                    } finally { lock.unlock(); }
                });
                deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
                while (lock.getQueueLength() < 1 && System.nanoTime() < deadline) Thread.sleep(1);
                assertEquals(1, lock.getQueueLength());
                second = workers.submit(() -> collect(store, read(25, all())));
                deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
                while (lock.getQueueLength() < 2 && System.nanoTime() < deadline) Thread.sleep(1);
                assertEquals(2, lock.getQueueLength());
            }
            assertEquals(List.of(new Entry("01", 20, "bb")), first.get(2, TimeUnit.SECONDS).scans().get(0));
            between.get(2, TimeUnit.SECONDS);
            assertEquals("A queued reader must replay again after maintenance drops its cached tail",
                    List.of(new Entry("01", 20, "bb")), second.get(2, TimeUnit.SECONDS).scans().get(0));
        } finally { workers.shutdownNow(); }
    }

    @Test(timeout = 15000) public void emptyMemtablesDoNotMeanBackgroundCompactionIsIdle() throws Exception {
        var path = temporary.newFolder().toPath();
        try (var objects = new TestStores.FakeS3(); var store = TestStores.open(path, 1024, objects.endpoint())) {
            objects.fault.set("pause-put");
            try {
                var expected = new ArrayList<Entry>();
                for (int group = 0; group < 4; group++) {
                    var rows = new ArrayList<Protocol.Mutation>();
                    for (int i = 0; i < 6; i++) {
                        String key = String.format("%04x", group * 6 + i);
                        rows.add(put(key, 10, key)); expected.add(new Entry(key, 10, key));
                    }
                    writeAndWait(store, new Write(rows));
                    store.flush();
                }
                assertTrue(objects.uploadEntered.await(5, TimeUnit.SECONDS));
                var busy = store.stats();
                assertEquals(0, busy.memoryCharge());
                assertEquals(0, busy.frozenMemtables());
                assertTrue(busy.backgroundCompacting());
                assertEquals(4, busy.levelZeroRuns());
                assertEquals(0, busy.levelOneBytes());
                assertTrue(busy.levelZeroBytes() > 0);
                assertEquals(busy.levelZeroBytes(), busy.compactionEligibleBytes());
                assertEquals(expected, collect(store, read(10, all())).scans().get(0));
                objects.uploadRelease.countDown();
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                IndexStore.Stats idle;
                do { idle = store.stats(); Thread.sleep(1); }
                while ((idle.backgroundFlushing() || idle.backgroundCompacting()) && System.nanoTime() < deadline);
                assertFalse(idle.backgroundFlushing()); assertFalse(idle.backgroundCompacting());
                assertEquals(0, idle.compactionEligibleBytes());
                assertEquals(0, idle.levelZeroRuns()); assertEquals(0, idle.levelZeroBytes());
                assertEquals(1, idle.runCount());
                assertEquals(objects.objects.values().stream().mapToLong(bytes -> bytes.length).sum(), idle.levelOneBytes());
                assertEquals(expected, collect(store, read(10, all())).scans().get(0));
            } finally { objects.uploadRelease.countDown(); }
        }
    }

    private static Throwable failure(CompletableFuture<Ack> result) throws InterruptedException {
        try {
            result.get();
            return null;
        } catch (ExecutionException failed) {
            return failed.getCause();
        }
    }

    @Test public void conflictingVersionDoesNotRejectIndependentQueuedWrites() throws Exception {
        try (var store = TestStores.open(temporary.newFolder().toPath())) {
            writeAndWait(store, write(put("01", 10, "aa")));
            var results = List.of(store.writeAsync(write(put("01", 10, "bb"))),
                    store.writeAsync(write(put("02", 2, "cc"))),
                    store.writeAsync(write(put("02", 2, "cc"))),
                    store.writeAsync(write(put("01", 20, "dd"))));
            assertTrue(failure(results.get(0)) instanceof IndexStore.Conflict);
            for (int i = 1; i < results.size(); i++) assertNull(failure(results.get(i)));
            assertEquals(List.of(new Entry("01", 20, "dd"), new Entry("02", 2, "cc")),
                    collect(store, read(20, all())).scans().get(0));
        }
    }

    @Test(timeout = 10000) public void writesArrivingDuringLockWaitShareTheFirstDurableGroup() throws Exception {
        var path = temporary.newFolder().toPath();
        var first = write(put("01", 20, "bb"));
        var later = write(put("01", 10, "aa"));
        try (var store = TestStores.open(path);
             var lockFile = java.nio.channels.FileChannel.open(path.resolve("publish.lock"),
                     java.nio.file.StandardOpenOption.WRITE)) {
            CompletableFuture<Long> bytesAtFirstAck;
            CompletableFuture<Ack> second, conflict;
            try (var held = lockFile.lock()) {
                bytesAtFirstAck = store.writeAsync(first).thenApply(ack -> {
                    try { return java.nio.file.Files.size(path.resolve("journal")); }
                    catch (java.io.IOException error) { throw new java.io.UncheckedIOException(error); }
                });
                var field = IndexStore.class.getDeclaredField("queue");
                field.setAccessible(true);
                var queue = (java.util.Queue<?>) field.get(store);
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
                while (!queue.isEmpty() && System.nanoTime() < deadline) Thread.sleep(1);
                assertTrue("writer must be waiting after selecting its first request", queue.isEmpty());
                assertFalse(bytesAtFirstAck.isDone());
                second = store.writeAsync(later);
                conflict = store.writeAsync(write(put("01", 20, "cc")));
            }
            long expectedBytes = 8;
            for (var write : List.of(first, later))
                expectedBytes += 40 + Protocol.JSON.toJson(write).getBytes(java.nio.charset.StandardCharsets.UTF_8).length;
            assertEquals(expectedBytes, bytesAtFirstAck.get(5, TimeUnit.SECONDS).longValue());
            second.get(5, TimeUnit.SECONDS);
            assertTrue(failure(conflict) instanceof IndexStore.Conflict);
            assertEquals(List.of(new Entry("01", 10, "aa")), collect(store, read(15, all())).scans().get(0));
            assertEquals(List.of(new Entry("01", 20, "bb")), collect(store, read(25, all())).scans().get(0));
        }
    }

    @Test(timeout = 20000) public void slowReaderKeepsMemoryAndFilesWhileOlderTimestampsArrive() throws Exception {
        var path = temporary.newFolder().toPath();
        var executor = Executors.newSingleThreadExecutor();
        try (var store = TestStores.open(path)) {
            writeAndWait(store, write(put("01", 10, "aa"))); store.flush();
            writeAndWait(store, write(put("02", 10, "bb"))); store.flush();
            writeAndWait(store, write(put("03", 10, "cc")));
            var selected = new java.util.concurrent.CountDownLatch(1);
            var resume = new java.util.concurrent.CountDownLatch(1);
            var rows = new ArrayList<Entry>();
            var reading = executor.submit(() -> {
                store.stream(read(100, all()), new IndexStore.ReadSink() {
                    public void begin(long ts, int scans) {
                        selected.countDown();
                        try { assertTrue(resume.await(10, TimeUnit.SECONDS)); }
                        catch (InterruptedException e) { throw new AssertionError(e); }
                    }
                    public void entry(int scan, Entry entry) { rows.add(entry); }
                });
                return null;
            });
            try {
                assertTrue(selected.await(5, TimeUnit.SECONDS));
                writeAndWait(store, write(put("03", 20, "dd"), delete("01", 20)));
                store.flush(); store.compact();
            } finally { resume.countDown(); }
            reading.get(5, TimeUnit.SECONDS);
            assertEquals(List.of(new Entry("01", 10, "aa"), new Entry("02", 10, "bb"), new Entry("03", 10, "cc")), rows);
            assertEquals(List.of(new Entry("02", 10, "bb"), new Entry("03", 20, "dd")),
                    collect(store, read(100, all())).scans().get(0));
        } finally { executor.shutdownNow(); }
    }

    @Test(timeout = 20000) public void coldReadOpensFilesOutsidePublicationAndKeepsItsCapturedHistory() throws Exception {
        var path = temporary.newFolder().toPath();
        var workers = Executors.newFixedThreadPool(2);
        try (var objects = new TestStores.FakeS3();
             var store = TestStores.open(path, 4L << 20, objects.endpoint())) {
            writeAndWait(store, write(put("01", 10, "aa"))); store.flush();
            writeAndWait(store, write(put("02", 10, "bb"))); store.flush(); store.compact();
            assertEquals(0, store.stats().levelZeroRuns());
            assertTrue(store.stats().levelOneBytes() > 0);
            writeAndWait(store, write(put("03", 10, "cc")));
            objects.fault.set("pause-get");
            var reading = workers.submit(() -> collect(store, read(100, all())));
            try {
                assertTrue("cold file metadata read must reach the wire", objects.readEntered.await(5, TimeUnit.SECONDS));
                var changed = workers.submit(() -> {
                    writeAndWait(store, write(delete("01", 20), put("03", 20, "dd")));
                    store.flush(); store.compact();
                    return null;
                });
                changed.get(3, TimeUnit.SECONDS);
                assertFalse("the original read remains paused", reading.isDone());
            } finally { objects.readRelease.countDown(); }
            assertEquals(List.of(new Entry("01", 10, "aa"), new Entry("02", 10, "bb"),
                    new Entry("03", 10, "cc")), reading.get(5, TimeUnit.SECONDS).scans().get(0));
            assertEquals(List.of(new Entry("02", 10, "bb"), new Entry("03", 20, "dd")),
                    collect(store, read(100, all())).scans().get(0));
            assertEquals(List.of(new Entry("01", 10, "aa"), new Entry("02", 10, "bb"),
                    new Entry("03", 10, "cc")), collect(store, read(15, all())).scans().get(0));
        } finally { workers.shutdownNow(); }
    }

    @Test(timeout = 20000) public void selectedLevelOneRemainsReadableAfterAnotherPublisherReplacesIt() throws Exception {
        var path = temporary.newFolder().toPath();
        var executor = Executors.newSingleThreadExecutor();
        var selected = new java.util.concurrent.CountDownLatch(1);
        var resume = new java.util.concurrent.CountDownLatch(1);
        try (var writer = TestStores.open(path); var reader = TestStores.open(path)) {
            writeAndWait(writer, write(put("01", 10, "aa"))); writer.flush();
            writeAndWait(writer, write(put("02", 10, "bb"))); writer.flush(); writer.compact();
            var oldRuns = TestStores.layout(path).runs();
            assertTrue(oldRuns.stream().allMatch(run -> run.level() == 1));
            var actual = new ArrayList<Entry>();
            var reading = executor.submit(() -> {
                reader.stream(read(100, all()), new IndexStore.ReadSink() {
                    public void begin(long ts, int scans) {
                        selected.countDown();
                        try { assertTrue(resume.await(10, TimeUnit.SECONDS)); }
                        catch (InterruptedException error) { throw new AssertionError(error); }
                    }
                    public void entry(int scan, Entry entry) { actual.add(entry); }
                });
                return null;
            });
            try {
                assertTrue(selected.await(5, TimeUnit.SECONDS));
                writeAndWait(writer, write(put("01", 20, "cc"), delete("02", 20)));
                writer.flush(); writer.compact();
                assertTrue(TestStores.layout(path).runs().stream().noneMatch(oldRuns::contains));
                for (var old : oldRuns) assertEquals(old.bytes(), TestStores.objectBytes(path, old.name()));
            } finally { resume.countDown(); }
            reading.get(5, TimeUnit.SECONDS);
            assertEquals(List.of(new Entry("01", 10, "aa"), new Entry("02", 10, "bb")), actual);
            assertEquals(List.of(new Entry("01", 20, "cc")), collect(reader, read(100, all())).scans().get(0));
        } finally { resume.countDown(); executor.shutdownNow(); }
    }

    @Test(timeout = 20000) public void supersededCompactorDeletesOnlyItsOutputWithoutPublishingAgain() throws Exception {
        var path = temporary.newFolder().toPath();
        var worker = Executors.newSingleThreadExecutor();
        try (var objects = new TestStores.FakeS3();
             var first = TestStores.open(path, 4L << 20, objects.endpoint());
             var second = TestStores.open(path, 4L << 20, objects.endpoint())) {
            writeAndWait(first, write(put("01", 40, ""))); first.flush();
            writeAndWait(first, write(delete("01", 30), put("01", 20, "bb"), put("01", 10, "aa"))); first.flush();
            objects.fault.set("pause-put");
            var paused = worker.submit(first::compact);
            try {
                assertTrue(objects.uploadEntered.await(5, TimeUnit.SECONDS));
                second.compact();
                byte[] layout = java.nio.file.Files.readAllBytes(path.resolve("layout"));
                byte[] journal = java.nio.file.Files.readAllBytes(path.resolve("journal"));
                byte[] end = java.nio.file.Files.readAllBytes(path.resolve("journal.end"));
                objects.uploadRelease.countDown();
                var stats = paused.get(5, TimeUnit.SECONDS);
                assertArrayEquals("The loser must not republish the winner's layout", layout,
                        java.nio.file.Files.readAllBytes(path.resolve("layout")));
                assertArrayEquals(journal, java.nio.file.Files.readAllBytes(path.resolve("journal")));
                assertArrayEquals(end, java.nio.file.Files.readAllBytes(path.resolve("journal.end")));
                assertTrue(stats.supersededCompactionReadBytes() > 0);
                assertEquals(stats.compactionWriteBytes(), stats.supersededCompactionWriteBytes());
                assertEquals(0, second.stats().supersededCompactionWriteBytes());
                assertEquals("Only the winner's immutable object remains", 1, objects.objects.size());
                for (var store : List.of(first, second)) {
                    assertEquals(List.of(new Entry("01", 10, "aa")), collect(store, read(15, all())).scans().get(0));
                    assertEquals(List.of(new Entry("01", 20, "bb")), collect(store, read(25, all())).scans().get(0));
                    assertTrue(collect(store, read(35, all())).scans().get(0).isEmpty());
                    assertEquals(List.of(new Entry("01", 40, "")), collect(store, read(45, all())).scans().get(0));
                }
            } finally { objects.uploadRelease.countDown(); }
        } finally { worker.shutdownNow(); }
    }

    /**
     * Each batch i writes keys i and 0x8000+i; acknowledged batches are visible, also through a second
     * handle that must notice the other handle's frames, and batches are never split.
     */
    @Test(timeout = 60000) public void readsSeeAcknowledgedWritesWholeDuringFlushAndCompaction() throws Exception {
        var path = temporary.newFolder().toPath();
        int batches = 1500;
        var acknowledged = new AtomicInteger();
        var stop = new AtomicBoolean();
        var executor = Executors.newFixedThreadPool(6);
        try (var store = TestStores.open(path, 16 * 1024); var other = TestStores.open(path, 16 * 1024)) {
            var readers = new ArrayList<java.util.concurrent.Future<Integer>>();
            for (int r = 0; r < 4; r++) {
                var handle = r % 2 == 0 ? store : other;
                readers.add(executor.submit(() -> {
                int reads = 0;
                while (!stop.get()) {
                    int floor = acknowledged.get();
                    var rows = collect(handle, read(Long.MAX_VALUE, all())).scans().get(0);
                    int low = 0, high = 0;
                    for (var entry : rows) {
                        int key = Integer.parseInt(entry.key(), 16);
                        if (key < 0x8000) { assertEquals(++low, key); assertEquals(entry.key(), entry.value()); }
                        else assertEquals(0x8000 + ++high, key);
                    }
                    assertEquals("a batch was split", low, high);
                    assertTrue("acknowledged batch " + floor + " missing, saw " + low, low >= floor);
                    reads++;
                }
                return reads;
                }));
            }
            var compactor = executor.submit(() -> {
                while (!stop.get()) { store.compact(); Thread.sleep(5); }
                return null;
            });
            var submitted = new ArrayList<CompletableFuture<Ack>>();
            for (int i = 1; i <= batches; i++) {
                String low = String.format("%04x", i);
                int number = i;
                var result = store.writeAsync(write(put(low, i, low), put(String.format("%04x", 0x8000 + i), i, low)));
                result.thenRun(() -> acknowledged.accumulateAndGet(number, Math::max));
                submitted.add(result);
            }
            for (var result : submitted) result.get(30, TimeUnit.SECONDS);
            Thread.sleep(50);
            stop.set(true);
            int reads = 0;
            for (var reader : readers) reads += reader.get(30, TimeUnit.SECONDS);
            compactor.get(30, TimeUnit.SECONDS);
            assertTrue(reads > 0);
            assertEquals(2 * batches, collect(store, read(Long.MAX_VALUE, all())).scans().get(0).size());
            assertTrue(store.stats().flushBytes() > 0);
            assertTrue(store.stats().compactionWriteBytes() > 0);
        } finally {
            stop.set(true);
            executor.shutdownNow();
        }
        try (var reopened = TestStores.open(path, 16 * 1024)) {
            assertEquals(2 * batches, collect(reopened, read(Long.MAX_VALUE, all())).scans().get(0).size());
        }
    }

    @Test(timeout = 20000) public void replayedReadsDoNotWaitForABlockedWriter() throws Exception {
        var path = temporary.newFolder().toPath();
        var pool = Executors.newSingleThreadExecutor();
        try (var store = TestStores.open(path);
             var file = java.nio.channels.FileChannel.open(path.resolve("publish.lock"), java.nio.file.StandardOpenOption.WRITE)) {
            writeAndWait(store, write(put("01", 10, "aa")));
            try (var held = file.lock()) {
                // The writer holds the publication lock while it waits for the shared file lock.
                var blocked = pool.submit(() -> writeAndWait(store, write(put("01", 20, "bb"))));
                Thread.sleep(300);
                long started = System.nanoTime();
                assertEquals(List.of(new Entry("01", 10, "aa")), collect(store, read(Long.MAX_VALUE, point("01"))).scans().get(0));
                assertTrue("read waited for the writer", System.nanoTime() - started < TimeUnit.SECONDS.toNanos(2));
                assertThrows(ExecutionException.class, () -> blocked.get(10, TimeUnit.SECONDS));
            }
        } finally { pool.shutdownNow(); }
    }

    @Test(timeout = 60000) public void everyReadSeesTheLastAcknowledgedVersionOnBothHandles() throws Exception {
        var path = temporary.newFolder().toPath();
        var pool = Executors.newFixedThreadPool(5);
        var acked = new java.util.concurrent.atomic.AtomicLong();
        var stop = new AtomicBoolean();
        try (var writer = TestStores.open(path, 8192); var other = TestStores.open(path, 8192)) {
            var readers = new ArrayList<java.util.concurrent.Future<Integer>>();
            for (var store : List.of(writer, writer, other, other)) readers.add(pool.submit(() -> {
                int checked = 0;
                while (!stop.get()) {
                    long floor = acked.get();
                    var rows = collect(store, read(Long.MAX_VALUE, point("01"))).scans().get(0);
                    long seen = rows.isEmpty() ? 0 : rows.get(0).ts();
                    if (seen < floor) throw new AssertionError("saw ts " + seen + " after ACK of " + floor);
                    checked++;
                }
                return checked;
            }));
            var writing = pool.submit(() -> {
                for (long ts = 1; ts <= 300; ts++) {
                    writeAndWait(writer, write(put("01", ts, String.format("%04x", ts))));
                    acked.set(ts);
                }
                return null;
            });
            try { writing.get(45, TimeUnit.SECONDS); } finally { stop.set(true); }
            for (var reader : readers) assertTrue(reader.get(10, TimeUnit.SECONDS) > 0);
        } finally { stop.set(true); pool.shutdownNow(); }
    }
}
