package org.relive;

import org.junit.After;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.*;

/** Hand-derived writer boundaries using the real confirmation delay, files and metadata protocol. */
public class WriterReadinessTest {
    @Rule public TemporaryFolder temporary = new TemporaryFolder();
    private final java.util.concurrent.ExecutorService pool = Executors.newCachedThreadPool();
    private final MetaStore.Shard shard = new MetaStore.Shard("demo", "a");

    @After public void stop() { pool.shutdownNow(); }

    private ReliveClientConfig config(long rows, long bytes) {
        var database = new ReliveClientConfig.Database("dynamodb", "unused", "ns", URI.create("http://127.0.0.1:1"),
                "us-east-1", null, null, null, 2000, 2);
        return new ReliveClientConfig(temporary.getRoot().toPath(), "demo", List.of("a"), database, 3, 500,
                SegmentFormat.MAX_PAYLOAD_BYTES, bytes, rows, 30_000, 64 << 20, 256 * 1024, null,
                ReliveClientConfig.Maintenance.DEFAULTS);
    }

    private static Protocol.Write write(String key, String value) {
        return new Protocol.Write(List.of(new Protocol.Mutation(key, 5, value)));
    }

    private Layout layout(MemoryMetaStore store) throws IOException {
        var layout = Layout.EMPTY;
        for (var event : store.events(shard, 0, store.head(shard).generation())) layout = layout.apply(event);
        return layout;
    }

    @Test public void firstActivationWaitsFromConfirmationAndCountsQueuedWrites() throws Exception {
        var landed = new CountDownLatch(1);
        var confirm = new CountDownLatch(1);
        var firstReady = new AtomicBoolean(true);
        var activation = new AtomicLong();
        var store = new MemoryMetaStore() {
            @Override public Optional<AppendResult> append(Shard target, long expected, LayoutEvent event, Lease guard) throws IOException {
                var result = super.append(target, expected, event, guard);
                if (event instanceof LayoutEvent.Ready && firstReady.compareAndSet(true, false)) {
                    landed.countDown();
                    try {
                        if (!confirm.await(10, TimeUnit.SECONDS)) throw new IOException("Confirmation gate timed out");
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        throw new IOException(interrupted);
                    }
                }
                if (event instanceof LayoutEvent.Rotate) activation.compareAndSet(0, System.nanoTime());
                return result;
            }
        };
        var config = config(1000, 1 << 20);
        ReliveClient.initialize(config, store);
        try (var writer = ReliveClient.openExisting(config, store)) {
            var first = pool.submit(() -> writer.write("a", write("01", "aa")));
            assertTrue(landed.await(3, TimeUnit.SECONDS));
            // Registration has landed, but its caller has not received confirmation for at least 500 ms.
            assertThrows(java.util.concurrent.TimeoutException.class, () -> first.get(500, TimeUnit.MILLISECONDS));
            assertFalse(first.isDone());
            assertEquals(0, layout(store).segments().stream().filter(Layout.Segment::active).count());
            long confirmed = System.nanoTime();
            confirm.countDown();
            var second = pool.submit(() -> writer.write("a", write("02", "bb")));
            assertThrows(java.util.concurrent.TimeoutException.class, () -> first.get(100, TimeUnit.MILLISECONDS));
            assertEquals(1, first.get(10, TimeUnit.SECONDS).rows());
            assertEquals(1, second.get(10, TimeUnit.SECONDS).rows());
            assertTrue("registration confirmation starts the full wait", activation.get() - confirmed
                    >= TimeUnit.MILLISECONDS.toNanos(MetaStore.READY_WAIT_MS));
            var stats = writer.stats();
            assertEquals(2, stats.activationWaitingWrites());
            assertEquals(1, stats.timings().get("initial_activation_wait")[0]);
            assertEquals(0, stats.timings().get("initial_activation_wait")[1]);
            assertEquals(1, stats.timings().get("activation_wait")[0]);
        } finally { confirm.countDown(); }
    }

    @Test public void rowRotationCountsDeduplicatedDurableRowsAndKeepsTheWholeRecord() throws Exception {
        var spareLanded = new CountDownLatch(1);
        var confirmSpare = new CountDownLatch(1);
        var registrations = new AtomicInteger();
        var spare = new AtomicReference<UUID>();
        var confirmations = new ConcurrentHashMap<UUID, Long>();
        var activations = new ConcurrentHashMap<UUID, Long>();
        var store = new MemoryMetaStore() {
            @Override public Optional<AppendResult> append(Shard target, long expected, LayoutEvent event, Lease guard) throws IOException {
                var result = super.append(target, expected, event, guard);
                if (result.isPresent() && result.get().direct()) {
                    if (event instanceof LayoutEvent.Ready ready) {
                        if (registrations.incrementAndGet() == 2) {
                            spare.set(ready.segment());
                            spareLanded.countDown();
                            try {
                                if (!confirmSpare.await(10, TimeUnit.SECONDS)) throw new IOException("Confirmation gate timed out");
                            } catch (InterruptedException interrupted) {
                                Thread.currentThread().interrupt();
                                throw new IOException(interrupted);
                            }
                        }
                        confirmations.put(ready.segment(), System.nanoTime());
                    }
                    if (event instanceof LayoutEvent.Rotate rotate) activations.put(rotate.activated(), System.nanoTime());
                }
                return result;
            }
        };
        var config = config(3, 1 << 20);
        ReliveClient.initialize(config, store);
        try (var writer = ReliveClient.openExisting(config, store)) {
            var repeated = new Protocol.Mutation("01", 5, "aa");
            assertEquals(3, writer.write("a", new Protocol.Write(List.of(repeated, repeated, repeated))).rows());
            var first = layout(store).segments().stream().filter(Layout.Segment::active).findFirst().orElseThrow().id();
            assertEquals("duplicate request rows do not rotate a one-row segment", 0, writer.stats().rotations());
            assertTrue(spareLanded.await(3, TimeUnit.SECONDS));
            var record = new ArrayList<Protocol.Mutation>();
            for (int i = 2; i <= 5; i++) record.add(new Protocol.Mutation("0" + i, 5, "aa"));
            var full = pool.submit(() -> writer.write("a", new Protocol.Write(record)));
            assertEquals("the filling record's ACK does not wait for the spare", 4, full.get(1, TimeUnit.SECONDS).rows());
            confirmSpare.countDown();
            var next = pool.submit(() -> writer.write("a", write("06", "bb")));
            assertThrows(java.util.concurrent.TimeoutException.class, () -> next.get(100, TimeUnit.MILLISECONDS));
            assertEquals(1, next.get(10, TimeUnit.SECONDS).rows());
            assertTrue("the next segment waits from its own registration confirmation",
                    activations.get(spare.get()) - confirmations.get(spare.get())
                            >= TimeUnit.MILLISECONDS.toNanos(MetaStore.READY_WAIT_MS));
            var sealed = layout(store).segment(first);
            assertTrue(sealed.sealed());
            assertEquals("the four-row record crosses the three-row threshold whole", 5, sealed.rows());
            assertTrue(sealed.length() < config.segmentBytes());
            assertEquals(1, writer.stats().rotations());
        } finally { confirmSpare.countDown(); }
    }

    @Test public void byteRotationWorksBelowTheRowThresholdAndKeepsTheWholeRecord() throws Exception {
        var store = new MemoryMetaStore();
        var config = config(10_000, 64 * 1024);
        ReliveClient.initialize(config, store);
        try (var writer = ReliveClient.openExisting(config, store)) {
            writer.write("a", write("0000", "aa"));
            var first = layout(store).segments().stream().filter(Layout.Segment::active).findFirst().orElseThrow().id();
            var record = new ArrayList<Protocol.Mutation>();
            for (int i = 1; i <= 80; i++) record.add(new Protocol.Mutation("%04x".formatted(i), 5, "ab".repeat(1000)));
            var full = pool.submit(() -> writer.write("a", new Protocol.Write(record)));
            assertEquals(80, full.get(1, TimeUnit.SECONDS).rows());
            writer.write("a", write("00ff", "bb"));
            var sealed = layout(store).segment(first);
            assertTrue(sealed.sealed());
            assertEquals(81, sealed.rows());
            // Header + two record headers + one small row + eighty complete 1000-byte values.
            assertEquals(8 + 12 + (16 + 2 + 1) + 12 + 80 * (16 + 2 + 1000), sealed.length());
            assertTrue(sealed.length() >= config.segmentBytes());
            assertTrue(sealed.rows() < config.segmentRows());
            assertEquals(1, writer.stats().rotations());
        }
    }

    @Test public void lateRegistrationsAreSealedWithoutCloseAndFailedSealsDoNotCreateMoreSpares() throws Exception {
        var unknown = new AtomicReference<LayoutEvent.Ready>();
        var rejectSeals = new AtomicBoolean(true);
        var allowOriginal = new AtomicBoolean();
        var store = new MemoryMetaStore() {
            @Override public Optional<AppendResult> append(Shard target, long expected, LayoutEvent event, Lease guard) throws IOException {
                if (event instanceof LayoutEvent.Ready ready) {
                    unknown.compareAndSet(null, ready);
                    if (ready.id().equals(unknown.get().id()) && !allowOriginal.get())
                        throw new IOException("Registration outcome unknown");
                }
                if (event instanceof LayoutEvent.Seal && rejectSeals.get()) throw new IOException("Seal unavailable");
                return super.append(target, expected, event, guard);
            }
        };
        var config = config(1000, 1 << 20);
        ReliveClient.initialize(config, store);
        try (var writer = ReliveClient.openExisting(config, store)) {
            assertThrows(IOException.class, () -> writer.write("a", write("01", "aa")));
            var event = unknown.get();
            assertNotNull(event);
            assertTrue(store.find(shard, event.id()).isEmpty());
            // The original request lands only after its caller failed and a marker lookup still found nothing.
            store.land(shard, event);
            var foreign = UUID.randomUUID();
            store.land(shard, new LayoutEvent.Ready(UUID.randomUUID(), foreign, "another-owner", 1));
            for (int attempt = 0; attempt < 2; attempt++)
                assertThrows(IOException.class, () -> writer.write("a", write("02", "bb")));
            try (var files = Files.list(config.cfsRoot().resolve(store.catalog("demo").orElseThrow().storageId().toString()))) {
                assertEquals("failed cleanup never creates another segment file", 1,
                        files.filter(path -> path.getFileName().toString().endsWith(".seg")).count());
            }
            assertEquals(1, layout(store).segments().stream().filter(segment -> segment.owner().equals(event.owner()) && segment.ready()).count());
            rejectSeals.set(false);
            TestBounds.await("background empty seal without another write or close", () -> layout(store).segment(event.segment()).sealed());
            assertTrue(layout(store).segment(event.segment()).empty());
            assertTrue("another owner is never sealed", layout(store).segment(foreign).ready());
            // Even a very late duplicate of the old request cannot undo the empty seal.
            allowOriginal.set(true);
            assertFalse(store.append(shard, 0, event, null).orElseThrow().direct());
            assertTrue(layout(store).segment(event.segment()).sealed());
            writer.write("a", write("03", "cc"));
            TestBounds.await("one registered spare", () -> layout(store).segments().stream()
                    .filter(segment -> segment.owner().equals(event.owner()) && segment.ready()).count() == 1);
            assertEquals(1, store.events(shard, 0, store.head(shard).generation()).stream()
                    .filter(record -> record.id().equals(event.id())).count());
        }
    }
}
