package org.relive;

import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.IOException;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.*;

/**
 * Read consistencies over a shared layout cache: fresh reads take a head read that started after them; {@code after}
 * reads take a cached layout that covers the generations their writes returned; observed reads take a recent layout
 * and cached file sizes. Every case compares with the rows the test acknowledged.
 */
public class ConsistencyTest {
    @Rule public TemporaryFolder temporary = new TemporaryFolder();
    private MemoryMetaStore store;
    private final List<UUID> forgotten = new ArrayList<>();

    @Before public void initialize() throws IOException {
        store = new MemoryMetaStore();
        ReliveClient.initialize(config(1 << 20, defaults()), store);
    }

    @After public void restore() { SegmentWriter.forceHook = null; }

    private static ReliveClientConfig.Reads defaults() { return ReliveClientConfig.Reads.DEFAULTS; }

    private ReliveClientConfig config(long segmentBytes, ReliveClientConfig.Reads reads) {
        var database = new ReliveClientConfig.Database("dynamodb", "unused", "ns", URI.create("http://127.0.0.1:1"), "us-east-1",
                null, null, null, 2000, 2);
        return new ReliveClientConfig(temporary.getRoot().toPath(), "demo", List.of("a", "b"), database, 12, 500,
                SegmentFormat.MAX_PAYLOAD_BYTES, segmentBytes, 30_000, 64 << 20, 256 * 1024, null,
                ReliveClientConfig.Maintenance.DEFAULTS, reads);
    }

    private ReliveClient client(long segmentBytes, ReliveClientConfig.Reads reads) throws IOException {
        return ReliveClient.openExisting(config(segmentBytes, reads), store);
    }

    private ReliveClient client() throws IOException { return client(1 << 20, defaults()); }

    /** A client whose layouts are not shared with this process's other clients, as in another process. */
    private ReliveClient elsewhere(long segmentBytes, ReliveClientConfig.Reads reads) throws IOException {
        store.location = "elsewhere-" + UUID.randomUUID();
        try { return client(segmentBytes, reads); }
        finally { store.location = store; }
    }

    private static Protocol.Write write(String key, long ts, String value) {
        return new Protocol.Write(List.of(new Protocol.Mutation(key, ts, value)));
    }

    private static Protocol.Scan point(String key) { return new Protocol.Scan(key, true, key, true, false, 1); }

    private static List<Protocol.Entry> read(ReliveClient client, String shard, long ts, Protocol.Consistency consistency,
                                             Protocol.Scan... scans) throws IOException {
        var list = scans.length == 0 ? List.of(new Protocol.Scan(null, false, null, false, false, 0)) : List.of(scans);
        var found = new ArrayList<Protocol.Entry>();
        client.stream(shard, new Protocol.Read(ts, list), new ReliveClient.ReadSink() {
            @Override public void begin(long observed, int count) {}
            @Override public void entry(int scan, Protocol.Entry entry) { found.add(entry); }
        }, consistency);
        return found;
    }

    private Layout layout(String shard) throws IOException {
        var target = new MetaStore.Shard("demo", shard);
        var layout = Layout.EMPTY;
        for (var event : store.events(target, 0, store.head(target).generation())) layout = layout.apply(event);
        return layout;
    }

    /** Readers in this process no longer know the shard's writers, as readers in another process. */
    private void forgetWriters(String shard) throws IOException {
        var storage = store.catalog("demo").orElseThrow().storageId();
        for (var segment : layout(shard).segments()) {
            LocalSegments.forget(storage, segment.id());
            forgotten.add(segment.id());
        }
    }

    /** Waits until the writers' next spare is registered: its publication reads the head in the background. */
    private void awaitSpare() throws Exception {
        await("a spare", () -> layout("a").segments().stream().anyMatch(Layout.Segment::ready));
    }

    private static void await(String what, java.util.concurrent.Callable<Boolean> condition) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (!condition.call()) {
            if (System.nanoTime() > deadline) fail("Timed out waiting for " + what);
            Thread.sleep(10);
        }
    }

    @Test public void writesReturnTheActivationGenerationOfTheirSegment() throws Exception {
        try (var writer = client(64 * 1024, defaults())) {
            var first = writer.write("a", write("01", 1, "aa")).dependency();
            var storage = store.catalog("demo").orElseThrow().storageId().toString();
            assertEquals(new Protocol.Dependency(storage, "demo", "a", first.generation()), first);
            var active = layout("a").segments().stream().filter(Layout.Segment::active).findFirst().orElseThrow();
            assertTrue("the activation is in the layout at that generation", first.generation() <= store.generation(new MetaStore.Shard("demo", "a")));
            assertEquals(first, writer.write("a", write("02", 1, "aa")).dependency());
            // Writes that rotate into a new segment depend on its later activation.
            Protocol.Dependency later = first;
            for (int i = 0; later.generation() == first.generation(); i++) {
                if (i > 1000) fail("no rotation");
                later = writer.write("a", write(String.format("%04d", i), 2, "ab".repeat(400))).dependency();
            }
            assertTrue(later.generation() > first.generation());
            assertNotNull(active);
        }
    }

    @Test public void aSatisfiedDependencyIsReadWithoutAHeadRead() throws Exception {
        try (var writer = client(); var reader = client()) {
            var dependency = writer.write("a", write("01", 5, "aa")).dependency();
            awaitSpare();
            read(reader, "a", 9, Protocol.Consistency.FRESH);
            long heads = store.heads;
            assertEquals(List.of(new Protocol.Entry("01", 5, "aa")), read(reader, "a", 9, Protocol.Consistency.after(dependency)));
            writer.write("a", write("01", 6, "bb"));
            // The new row is in a segment the cached layout lists; its tail is read fresh.
            assertEquals(List.of(new Protocol.Entry("01", 6, "bb")), read(reader, "a", 9, Protocol.Consistency.after(dependency)));
            assertEquals("no head read for a covered dependency", heads, store.heads);
        }
    }

    @Test public void aDependencyNewerThanTheCachedLayoutCatchesUpWhereAnObservedReadMayNot() throws Exception {
        try (var reader = elsewhere(1 << 20, defaults()); var writer = client(64 * 1024, defaults())) {
            var first = writer.write("a", write("0001", 1, "aa")).dependency();
            assertEquals(1, read(reader, "a", 9, Protocol.Consistency.after(first)).size());
            Protocol.Dependency later = first;
            int written = 1;
            while (later.generation() == first.generation()) {
                later = writer.write("a", write(String.format("%04d", ++written), 1, "ab".repeat(400))).dependency();
                if (written > 1000) fail("no rotation");
            }
            String last = String.format("%04d", written);
            awaitSpare();
            // The cached layout predates the segment holding the last row.
            var observed = read(reader, "a", 9, Protocol.Consistency.observed(60_000), point(last));
            assertEquals("an observed read on the cached layout misses the new segment", List.of(), observed);
            long heads = store.heads;
            var caught = read(reader, "a", 9, Protocol.Consistency.after(later), point(last));
            assertEquals(1, caught.size());
            assertEquals(heads + 1, store.heads);
            assertEquals(written, read(reader, "a", 9, Protocol.Consistency.after(later)).size());
        }
    }

    @Test public void aDependencyOfAnotherShardOrIncarnationIsRejected() throws IOException {
        try (var writer = client(); var reader = client()) {
            var dependency = writer.write("a", write("01", 5, "aa")).dependency();
            for (var wrong : List.of(new Protocol.Dependency(dependency.storage(), "demo", "b", dependency.generation()),
                    new Protocol.Dependency(UUID.randomUUID().toString(), "demo", "a", dependency.generation()))) {
                try {
                    read(reader, "a", 9, Protocol.Consistency.after(wrong));
                    fail("a dependency names its shard and index incarnation");
                } catch (IllegalArgumentException expected) { /* ok */ }
            }
            try {
                Protocol.Dependency.max(dependency, new Protocol.Dependency(dependency.storage(), "demo", "b", 1));
                fail("dependencies of different shards do not combine");
            } catch (IllegalArgumentException expected) { /* ok */ }
        }
    }

    @Test public void unsharedLayoutsStillCheckDependenciesAndObservedReadsTakeFreshLayouts() throws Exception {
        var unshared = new ReliveClientConfig.Reads("adaptive", "direct", "client", 0, 60_000, 600_000, 900_000, 5_000);
        try (var writer = client(); var reader = client(1 << 20, unshared)) {
            var dependency = writer.write("a", write("01", 5, "aa")).dependency();
            awaitSpare();
            assertEquals(1, read(reader, "a", 9, Protocol.Consistency.after(dependency)).size());
            for (var wrong : List.of(new Protocol.Dependency(dependency.storage(), "demo", "b", dependency.generation()),
                    new Protocol.Dependency(UUID.randomUUID().toString(), "demo", "a", dependency.generation()),
                    new Protocol.Dependency(dependency.storage(), "other", "a", dependency.generation()))) {
                try {
                    read(reader, "a", 9, Protocol.Consistency.after(wrong));
                    fail("an unshared layout still checks which index and shard a dependency names: " + wrong);
                } catch (IllegalArgumentException expected) { /* ok */ }
            }
            var unreached = new Protocol.Dependency(dependency.storage(), "demo", "a", dependency.generation() + 1000);
            try {
                read(reader, "a", 9, Protocol.Consistency.after(unreached));
                fail("a generation the shard never reached fails");
            } catch (IOException expected) {
                assertTrue(expected.getMessage(), expected.getMessage().contains("no layout of generation"));
            }
            long heads = store.heads;
            read(reader, "a", 9, Protocol.Consistency.observed(60_000));
            assertEquals("an unshared observed read takes a fresh layout", heads + 1, store.heads);
            var reads = reader.stats().reads();
            assertEquals(1L, (long) reads.get("observed_queries"));
            assertEquals(1L, (long) reads.get("observed_fresh_layouts"));
            assertEquals(5L, (long) reads.get("after_queries"));
        }
    }

    @Test public void aDependencyIsCheckedWithoutReadingData() throws Exception {
        try (var writer = client(); var reader = elsewhere(1 << 20, defaults())) {
            var dependency = writer.write("a", write("01", 5, "aa")).dependency();
            awaitSpare();
            reader.check("a", dependency);
            long heads = store.heads;
            reader.check("a", dependency);
            assertEquals("a covered dependency costs no head read", heads, store.heads);
            try {
                reader.check("a", new Protocol.Dependency(UUID.randomUUID().toString(), "demo", "a", dependency.generation()));
                fail("another incarnation");
            } catch (IllegalArgumentException expected) { /* ok */ }
            try {
                reader.check("a", new Protocol.Dependency(dependency.storage(), "demo", "a", dependency.generation() + 1000));
                fail("an unreached generation");
            } catch (IOException expected) { /* ok */ }
            assertEquals(0L, (long) reader.stats().reads().get("scans"));
        }
    }

    @Test public void dependenciesOfSeveralWritersCombineByMaximum() throws IOException {
        try (var reader = elsewhere(1 << 20, defaults()); var one = client(); var two = client()) {
            read(reader, "a", 9, Protocol.Consistency.FRESH);
            var first = one.write("a", write("01", 5, "aa")).dependency();
            var second = two.write("a", write("02", 5, "bb")).dependency();
            assertNotEquals("each writer activated its own segment", first.generation(), second.generation());
            var both = Protocol.Dependency.max(first, second);
            assertEquals(Math.max(first.generation(), second.generation()), both.generation());
            assertEquals(2, read(reader, "a", 9, Protocol.Consistency.after(both)).size());
        }
    }

    @Test public void freshReadsReadTheHeadEachTime() throws Exception {
        try (var writer = client(); var reader = client()) {
            writer.write("a", write("01", 5, "aa"));
            awaitSpare();
            long heads = store.heads;
            for (int i = 0; i < 3; i++) read(reader, "a", 9, Protocol.Consistency.FRESH);
            assertEquals(heads + 3, store.heads);
        }
    }

    @Test public void aReadPastItsDeadlineFails() throws IOException {
        var reads = new ReliveClientConfig.Reads("adaptive", "direct", "process", 0, 60_000, 1_000, 900_000, 5_000);
        try (var writer = client(); var reader = client(1 << 20, reads)) {
            for (int i = 0; i < 300; i++) writer.write("a", write(String.format("%04d", i), 5, "aa"));
            try {
                reader.stream("a", new Protocol.Read(9, List.of(new Protocol.Scan(null, false, null, false, false, 0))),
                        new ReliveClient.ReadSink() {
                            @Override public void begin(long observed, int count) {}
                            @Override public void entry(int scan, Protocol.Entry entry) {
                                if (entry.key().equals("0000")) {
                                    try { Thread.sleep(1_100); } catch (InterruptedException e) { throw new IllegalStateException(e); }
                                }
                            }
                        });
                fail("a read longer than query_max_ms fails instead of completing");
            } catch (IOException expected) {
                assertTrue(expected.getMessage(), expected.getMessage().contains("query_max_ms"));
            }
        }
    }

    @Test public void aRecordWhoseForceFailedIsNotReadByLocalOrExternalFreshReads() throws Exception {
        try (var writer = client(); var reader = client()) {
            writer.write("a", write("01", 5, "aa"));
            var segment = layout("a").segments().stream().filter(Layout.Segment::active).findFirst().orElseThrow().id();
            SegmentWriter.forceHook = failing -> { throw new IOException("injected force failure"); };
            try {
                writer.write("a", write("02", 5, "bb"));
                fail("the force failed");
            } catch (IOException expected) { /* outcome unknown */ }
            SegmentWriter.forceHook = null;
            // In this process the writer's durable end excludes it at once.
            assertEquals(List.of(new Protocol.Entry("01", 5, "aa")), read(reader, "a", 9, Protocol.Consistency.FRESH));
            // Once the seal at the last durable length is published, readers elsewhere exclude it too.
            await("the seal", () -> layout("a").segment(segment).sealed());
            forgetWriters("a");
            try (var external = elsewhere(1 << 20, defaults())) {
                assertEquals(List.of(new Protocol.Entry("01", 5, "aa")), read(external, "a", 9, Protocol.Consistency.FRESH));
            }
        }
    }

    /**
     * A record whose force failed is complete in the file. A reader in another process may read it through a layout that
     * still lists its segment as ACTIVE, as a fresh read could before the seal; once a layout it takes shows the seal at
     * the last durable length, the record is gone, for observed reads as for fresh ones.
     */
    @Test public void aRecordWhoseForceFailedLeavesObservedReadsOnceTheirLayoutShowsTheSeal() throws Exception {
        try (var writer = client(); var reader = elsewhere(1 << 20, defaults())) {
            writer.write("a", write("01", 5, "aa"));
            var segment = layout("a").segments().stream().filter(Layout.Segment::active).findFirst().orElseThrow().id();
            forgetWriters("a");
            assertEquals(1, read(reader, "a", 9, Protocol.Consistency.observed(60_000)).size());
            SegmentWriter.forceHook = failing -> { throw new IOException("injected force failure"); };
            try {
                writer.write("a", write("02", 5, "bb"));
                fail("the force failed");
            } catch (IOException expected) { /* outcome unknown */ }
            SegmentWriter.forceHook = null;
            await("the seal", () -> layout("a").segment(segment).sealed());
            // The cached layout still lists the segment as ACTIVE: the observed tail may include the unknown write.
            assertEquals(List.of(new Protocol.Entry("01", 5, "aa"), new Protocol.Entry("02", 5, "bb")),
                    read(reader, "a", 9, Protocol.Consistency.observed(60_000)));
            // A layout that shows the seal ends the segment at its final length.
            assertEquals(List.of(new Protocol.Entry("01", 5, "aa")), read(reader, "a", 9, Protocol.Consistency.observed(0)));
            assertEquals(List.of(new Protocol.Entry("01", 5, "aa")), read(reader, "a", 9, Protocol.Consistency.observed(60_000)));
        }
    }

    @Test public void sameMountReadersUseThePageCacheForWritersOnTheirSuperblock() throws IOException {
        org.junit.Assume.assumeTrue("cached sizes need the native library", NativeIo.available());
        var reads = new ReliveClientConfig.Reads("adaptive", "page_cache", "process", 0, 60_000, 600_000, 900_000, 5_000);
        try (var writer = client(); var reader = client(1 << 20, reads)) {
            writer.write("a", write("01", 5, "aa"));
            var segment = layout("a").segments().stream().filter(Layout.Segment::active).findFirst().orElseThrow();
            var mount = ReliveClient.mount(temporary.getRoot().toPath().resolve(store.catalog("demo").orElseThrow().storageId().toString()));
            assertNotNull(mount);
            assertTrue(segment.owner(), segment.owner().endsWith("@" + mount));
            forgetWriters("a");
            long before = ProcessMetrics.tailSameMount.sum();
            assertEquals(List.of(new Protocol.Entry("01", 5, "aa")), read(reader, "a", 9, Protocol.Consistency.FRESH));
            assertTrue(ProcessMetrics.tailSameMount.sum() > before);
        }
    }

    @Test public void byDefaultOtherProcessesWritersAreReadUncachedEvenOnTheSameMount() throws IOException {
        org.junit.Assume.assumeTrue("exact uncached reads need the native library", NativeIo.available());
        try (var writer = client(); var reader = client()) {
            writer.write("a", write("01", 5, "aa"));
            forgetWriters("a");
            long sameMount = ProcessMetrics.tailSameMount.sum(), direct = ProcessMetrics.tailDirectExact.sum();
            assertEquals(List.of(new Protocol.Entry("01", 5, "aa")), read(reader, "a", 9, Protocol.Consistency.FRESH));
            assertEquals(sameMount, ProcessMetrics.tailSameMount.sum());
            assertTrue(ProcessMetrics.tailDirectExact.sum() > direct);
        }
    }
}
