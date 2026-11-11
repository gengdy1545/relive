package org.relive;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.relive.Protocol.*;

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

    private static Throwable failure(CompletableFuture<Ack> result) throws InterruptedException {
        try {
            result.get();
            return null;
        } catch (ExecutionException failed) {
            return failed.getCause();
        }
    }

    @Test public void conflictingVersionDoesNotRejectIndependentQueuedWrites() throws Exception {
        try (var store = new IndexStore(temporary.newFolder().toPath())) {
            store.write(write(put("01", 10, "aa")));
            var results = List.of(store.writeAsync(write(put("01", 10, "bb"))),
                    store.writeAsync(write(put("02", 2, "cc"))),
                    store.writeAsync(write(put("02", 2, "cc"))),
                    store.writeAsync(write(put("01", 20, "dd"))));
            assertTrue(failure(results.get(0)) instanceof IndexStore.Conflict);
            for (int i = 1; i < results.size(); i++) assertNull(failure(results.get(i)));
            assertEquals(List.of(new Entry("01", 20, "dd"), new Entry("02", 2, "cc")),
                    store.read(read(20, all())).scans().get(0));
        }
    }

    @Test(timeout = 20000) public void slowReaderKeepsMemoryAndFilesWhileOlderTimestampsArrive() throws Exception {
        var path = temporary.newFolder().toPath();
        var executor = Executors.newSingleThreadExecutor();
        try (var store = new IndexStore(path)) {
            store.write(write(put("01", 10, "aa"))); store.flush();
            store.write(write(put("02", 10, "bb"))); store.flush();
            store.write(write(put("03", 10, "cc")));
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
                store.write(write(put("03", 20, "dd"), delete("01", 20)));
                store.flush(); store.compact();
            } finally { resume.countDown(); }
            reading.get(5, TimeUnit.SECONDS);
            assertEquals(List.of(new Entry("01", 10, "aa"), new Entry("02", 10, "bb"), new Entry("03", 10, "cc")), rows);
            assertEquals(List.of(new Entry("02", 10, "bb"), new Entry("03", 20, "dd")),
                    store.read(read(100, all())).scans().get(0));
        } finally { executor.shutdownNow(); }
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
        try (var store = new IndexStore(path, 16 * 1024); var other = new IndexStore(path, 16 * 1024)) {
            var readers = new ArrayList<java.util.concurrent.Future<Integer>>();
            for (int r = 0; r < 4; r++) {
                var handle = r % 2 == 0 ? store : other;
                readers.add(executor.submit(() -> {
                int reads = 0;
                while (!stop.get()) {
                    int floor = acknowledged.get();
                    var rows = handle.read(read(Long.MAX_VALUE, all())).scans().get(0);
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
            assertEquals(2 * batches, store.read(read(Long.MAX_VALUE, all())).scans().get(0).size());
            assertTrue(store.stats().flushBytes() > 0);
            assertTrue(store.stats().compactionWriteBytes() > 0);
        } finally {
            stop.set(true);
            executor.shutdownNow();
        }
        try (var reopened = new IndexStore(path, 16 * 1024)) {
            assertEquals(2 * batches, reopened.read(read(Long.MAX_VALUE, all())).scans().get(0).size());
        }
    }
}
