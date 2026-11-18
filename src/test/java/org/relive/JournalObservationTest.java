package org.relive;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import static org.relive.TestStores.collect;
import static org.relive.TestStores.writeAndWait;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.MappedByteBuffer;
import java.nio.channels.*;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.*;
import static org.relive.IndexStoreTest.*;

public class JournalObservationTest {
    @Rule public TemporaryFolder temporary = new TemporaryFolder();

    @Test(timeout = 15000) public void concurrentReadsShareOnlyObservationsStartedAfterTheirArrival() throws Exception {
        var path = temporary.newFolder().toPath();
        var readers = Executors.newFixedThreadPool(3);
        try (var store = TestStores.open(path)) {
            writeAndWait(store, write(put("01", 10, "aa")));
            var field = IndexStore.class.getDeclaredField("journal");
            field.setAccessible(true);
            var channel = new ObservedChannel((FileChannel) field.get(store));
            field.set(store, channel);
            try {
                var first = readers.submit(() -> collect(store, read(10, all())));
                assertTrue(channel.entered.await(2, TimeUnit.SECONDS));
                var second = readers.submit(() -> collect(store, read(10, all())));
                var third = readers.submit(() -> collect(store, read(10, all())));
                var arrivalsField = IndexStore.class.getDeclaredField("readArrivals");
                arrivalsField.setAccessible(true);
                var arrivals = (java.util.concurrent.atomic.AtomicLong) arrivalsField.get(store);
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
                while (arrivals.get() < 3 && System.nanoTime() < deadline) Thread.sleep(1);
                assertEquals(3, arrivals.get());
                channel.release.countDown();
                for (var result : List.of(first, second, third))
                    assertEquals(List.of(new Protocol.Entry("01", 10, "aa")),
                            result.get(2, TimeUnit.SECONDS).scans().get(0));
                assertEquals("later arrivals need one fresh observation, shared by queued readers", 2, channel.calls.get());

                try (var remote = TestStores.open(path)) {
                    writeAndWait(remote, write(put("01", 20, "bb"), delete("01", 30), put("01", 40, "cc")));
                }
                assertEquals(List.of(new Protocol.Entry("01", 20, "bb")), collect(store, read(25, all())).scans().get(0));
                assertTrue(collect(store, read(35, all())).scans().get(0).isEmpty());
                assertEquals(List.of(new Protocol.Entry("01", 40, "cc")), collect(store, read(45, all())).scans().get(0));
                assertEquals(List.of(new Protocol.Entry("01", 10, "aa")), collect(store, read(15, all())).scans().get(0));
            } finally { channel.release.countDown(); }
        } finally { readers.shutdownNow(); }
    }

    @Test(timeout = 15000) public void ackDuringAnObservationRequiresAFreshCheckForLaterReaders() throws Exception {
        var path = temporary.newFolder().toPath();
        var readers = Executors.newFixedThreadPool(2);
        try (var store = TestStores.open(path)) {
            writeAndWait(store, write(put("01", 10, "aa")));
            var field = IndexStore.class.getDeclaredField("journal");
            field.setAccessible(true);
            var channel = new ObservedChannel((FileChannel) field.get(store));
            field.set(store, channel);
            try {
                var first = readers.submit(() -> collect(store, read(25, all())));
                assertTrue(channel.entered.await(2, TimeUnit.SECONDS));
                try (var remote = TestStores.open(path)) { writeAndWait(remote, write(put("01", 20, "bb"))); }
                var later = readers.submit(() -> collect(store, read(25, all())));
                var arrivalsField = IndexStore.class.getDeclaredField("readArrivals");
                arrivalsField.setAccessible(true);
                var arrivals = (java.util.concurrent.atomic.AtomicLong) arrivalsField.get(store);
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
                while (arrivals.get() < 2 && System.nanoTime() < deadline) Thread.sleep(1);
                assertEquals(2, arrivals.get());
                channel.release.countDown();
                // The first read overlaps the remote write and may capture either complete view.
                assertTrue(List.of(List.of(new Protocol.Entry("01", 10, "aa")),
                        List.of(new Protocol.Entry("01", 20, "bb"))).contains(first.get(2, TimeUnit.SECONDS).scans().get(0)));
                assertEquals(List.of(new Protocol.Entry("01", 20, "bb")), later.get(2, TimeUnit.SECONDS).scans().get(0));
            } finally { channel.release.countDown(); }
        } finally { readers.shutdownNow(); }
    }

    /** Gates the actual channel boundary; production has no fault-injection switch. */
    private static final class ObservedChannel extends FileChannel {
        private final FileChannel delegate;
        final AtomicInteger calls = new AtomicInteger();
        final CountDownLatch entered = new CountDownLatch(1), release = new CountDownLatch(1);
        ObservedChannel(FileChannel delegate) { this.delegate = delegate; }
        @Override public long size() throws IOException {
            long observed = delegate.size();
            if (calls.incrementAndGet() == 1) {
                entered.countDown();
                try {
                    if (!release.await(5, TimeUnit.SECONDS)) throw new IOException("Observation gate timed out");
                } catch (InterruptedException error) {
                    Thread.currentThread().interrupt(); throw new IOException(error);
                }
            }
            return observed;
        }
        @Override public int read(ByteBuffer bytes) throws IOException { return delegate.read(bytes); }
        @Override public int read(ByteBuffer bytes, long at) throws IOException { return delegate.read(bytes, at); }
        @Override public long read(ByteBuffer[] bytes, int offset, int length) throws IOException { return delegate.read(bytes, offset, length); }
        @Override public int write(ByteBuffer bytes) throws IOException { return delegate.write(bytes); }
        @Override public int write(ByteBuffer bytes, long at) throws IOException { return delegate.write(bytes, at); }
        @Override public long write(ByteBuffer[] bytes, int offset, int length) throws IOException { return delegate.write(bytes, offset, length); }
        @Override public long position() throws IOException { return delegate.position(); }
        @Override public FileChannel position(long at) throws IOException { delegate.position(at); return this; }
        @Override public FileChannel truncate(long size) throws IOException { delegate.truncate(size); return this; }
        @Override public void force(boolean metadata) throws IOException { delegate.force(metadata); }
        @Override public long transferTo(long at, long count, WritableByteChannel target) throws IOException { return delegate.transferTo(at, count, target); }
        @Override public long transferFrom(ReadableByteChannel source, long at, long count) throws IOException { return delegate.transferFrom(source, at, count); }
        @Override public MappedByteBuffer map(MapMode mode, long at, long size) throws IOException { return delegate.map(mode, at, size); }
        @Override public FileLock lock(long at, long size, boolean shared) throws IOException { return delegate.lock(at, size, shared); }
        @Override public FileLock tryLock(long at, long size, boolean shared) throws IOException { return delegate.tryLock(at, size, shared); }
        @Override protected void implCloseChannel() throws IOException { delegate.close(); }
    }
}
