package org.relive;

import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.nio.channels.ClosedByInterruptException;
import java.nio.file.Files;
import java.util.ArrayDeque;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.*;

/** Exercises the writer used by append, independently of any client-level phase protocol. */
public class ShardWriterSwitchTest {
    @Rule public TemporaryFolder directory = new TemporaryFolder();
    private final MemoryMetaStore store = new MemoryMetaStore();
    private final ClientMetrics metrics = new ClientMetrics();
    private final LayoutReader layouts = new LayoutReader(store, new MetaStore.Shard("demo", "a"), 12, IoExecutor.POOL, metrics);
    private final ArrayDeque<Runnable> rotations = new ArrayDeque<>();
    private ShardWriter writer;

    @Before public void open() throws IOException {
        store.initialize(new MetaStore.IndexCatalog("demo", UUID.randomUUID(), List.of("a")));
        writer = newWriter(new ReliveClientConfig.GroupCommit(0, 4));
    }

    private ShardWriter newWriter(ReliveClientConfig.GroupCommit group) {
        return new ShardWriter(directory.getRoot().toPath(), layouts, "client-" + UUID.randomUUID(), null,
                1 << 20, 10_000, SegmentFormat.MAX_PAYLOAD_BYTES, 30_000, Runnable::run, rotations::add,
                metrics, group);
    }

    @After public void close() {
        writer.close(5000);
        layouts.close();
    }

    private void append(String key) throws IOException {
        append(writer, key);
    }

    private static void append(ShardWriter destination, String key) throws IOException {
        var rows = SegmentFormat.rows(List.of(new SortedRun.Row(key, 1, "ab")), SegmentFormat.MAX_PAYLOAD_BYTES);
        destination.append(rows, 1, 1, key, key);
    }

    @Test public void validatesBothBudgetsAndRejectsStaleOrClosedWritersWithoutChangingTheWait() throws Exception {
        assertEquals(4, writer.switchGroupWait(0, 1000));
        assertEquals(4, writer.switchGroupWait(1000, 1000));
        assertThrows(IllegalArgumentException.class, () -> writer.switchGroupWait(-1, 0));
        assertThrows(IllegalArgumentException.class, () -> writer.switchGroupWait(1000, 100_001));
        assertThrows(IOException.class, () -> writer.switchGroupWait(0, 0));
        assertEquals(4, writer.switchGroupWait(1000, 0));
        writer.close(5000);
        assertThrows(IOException.class, () -> writer.switchGroupWait(0, 0));
    }

    @Test(timeout = 20000) public void switchingOneWriterLeavesAStalePeerDetectableOnTheSameShard() throws Exception {
        var peer = newWriter(new ReliveClientConfig.GroupCommit(1000, 3));
        try {
            assertEquals(4, writer.switchGroupWait(0, 1000));
            writer.prime();
            peer.prime();
            append("00");
            append(peer, "01");
            assertEquals(4, writer.switchGroupWait(1000, 0));
            assertThrows(IOException.class, () -> peer.switchGroupWait(0, 0));
            assertEquals(3, peer.switchGroupWait(1000, 0));
            assertEquals(4, writer.switchGroupWait(0, 0));
        } finally {
            peer.close(5000);
        }
    }

    /** The singleton has no followers, spare I/O, rotation or lock competition after activation. */
    @Test(timeout = 20000) public void theActiveWriterActuallyEntersAndLeavesTheTimedWait() throws Exception {
        append("00");
        var active = layouts.fresh().segments().stream().filter(Layout.Segment::active).findFirst().orElseThrow();
        var threads = ManagementFactory.getThreadMXBean();
        long id = Thread.currentThread().getId();
        assertEquals(4, writer.switchGroupWait(0, 100_000));
        long before = threads.getThreadInfo(id).getWaitedCount();
        long queued = metrics.writerWait.fine()[1];
        append("01");
        assertTrue(threads.getThreadInfo(id).getWaitedCount() > before);
        assertTrue(metrics.writerWait.fine()[1] - queued >= TimeUnit.MICROSECONDS.toNanos(100_000));

        // A stale expected value must not silently acknowledge a switch or overwrite the actual setting.
        assertThrows(IOException.class, () -> writer.switchGroupWait(0, 1000));
        assertEquals(4, writer.switchGroupWait(100_000, 0));
        before = threads.getThreadInfo(id).getWaitedCount();
        append("02");
        assertEquals(before, threads.getThreadInfo(id).getWaitedCount());
        assertEquals(3, metrics.fsync.fine()[0]);
        assertEquals(active, layouts.fresh().segment(active.id()));
        var bytes = Files.readAllBytes(directory.getRoot().toPath().resolve(active.id() + ".seg"));
        int p = SegmentFormat.HEADER_BYTES;
        for (var key : List.of("00", "01", "02")) {
            var record = SegmentFormat.parse(bytes, p);
            assertEquals(SegmentFormat.Status.COMPLETE, record.status());
            assertEquals(List.of(new SortedRun.Row(key, 1, "ab")), record.rows());
            p = record.next();
        }
        assertEquals(bytes.length, p);
    }

    @Test(timeout = 20000) public void aBusyWriterRejectsTheSwitchInsteadOfWaitingForTheAppend() throws Exception {
        var entered = new CountDownLatch(1);
        var resume = new CountDownLatch(1);
        store.beforeAppend = (shard, event) -> {
            if (event instanceof LayoutEvent.Rotate) {
                entered.countDown();
                try { assertTrue(resume.await(5, TimeUnit.SECONDS)); }
                catch (InterruptedException interrupted) { throw new AssertionError(interrupted); }
            }
        };
        var pool = Executors.newFixedThreadPool(2);
        try {
            var first = pool.submit(() -> { append("00"); return null; });
            assertTrue(entered.await(10, TimeUnit.SECONDS));
            assertThrows(IOException.class, () -> writer.switchGroupWait(0, 1000));
            var caller = new CompletableFuture<Thread>();
            var second = pool.submit(() -> {
                caller.complete(Thread.currentThread());
                append("01");
                return null;
            });
            var follower = caller.get(2, TimeUnit.SECONDS);
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
            while (follower.getState() != Thread.State.WAITING && System.nanoTime() < deadline)
                Thread.sleep(1);
            assertEquals(Thread.State.WAITING, follower.getState());
            assertFalse(second.isDone());
            assertThrows(IOException.class, () -> writer.switchGroupWait(0, 0));
            resume.countDown();
            first.get(5, TimeUnit.SECONDS);
            second.get(5, TimeUnit.SECONDS);
            assertEquals(2, metrics.fsync.fine()[0]);
            assertEquals(4, writer.switchGroupWait(0, 1000));
        } finally {
            resume.countDown();
            pool.shutdown();
            assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test(timeout = 25000) public void rotationCannotEraseAnUnknownAppendOutcome() throws Exception {
        append("00");
        // FileChannel closes on interruption. The writer retires it through the same path as a failed force.
        try {
            Thread.currentThread().interrupt();
            var failure = assertThrows(IOException.class, () -> append("01"));
            assertTrue(failure.getCause() instanceof ClosedByInterruptException);
        } finally {
            Thread.interrupted();
        }
        assertThrows(IOException.class, () -> writer.switchGroupWait(0, 1000));
        rotations.remove().run();
        assertEquals(1, metrics.rotations.sum());
        append("01");
        assertEquals(2, metrics.fsync.fine()[0]);
        assertThrows(IOException.class, () -> writer.switchGroupWait(0, 0));
    }
}
