package org.relive;

import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.IOException;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static org.junit.Assert.*;

/** Reads see every write acknowledged before the call, with the requested version and tombstone rules. */
public class ConsistencyTest {
    @Rule public TemporaryFolder temporary = new TemporaryFolder();
    private MemoryMetaStore store;

    @Before public void initialize() throws IOException {
        store = new MemoryMetaStore();
        ReliveClient.initialize(config(1 << 20, defaults()), store);
    }


    private static ReliveClientConfig.Reads defaults() { return ReliveClientConfig.Reads.DEFAULTS; }

    private ReliveClientConfig config(long segmentBytes, ReliveClientConfig.Reads reads) {
        var database = new ReliveClientConfig.Database("dynamodb", "unused", "ns", URI.create("http://127.0.0.1:1"), "us-east-1",
                null, null, null, 2000, 2);
        return new ReliveClientConfig(temporary.getRoot().toPath(), "demo", List.of("a", "b"), database, 12, 500,
                SegmentFormat.MAX_PAYLOAD_BYTES, segmentBytes, 1_000_000, 30_000, 64 << 20, 256 * 1024, null,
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

    private static List<Protocol.Entry> read(ReliveClient client, String shard, long ts, Protocol.Scan... scans) throws IOException {
        var list = scans.length == 0 ? List.of(new Protocol.Scan(null, false, null, false, false, 0)) : List.of(scans);
        var found = new ArrayList<Protocol.Entry>();
        client.stream(shard, new Protocol.Read(ts, list), new ReliveClient.ReadSink() {
            @Override public void begin(long readTs, int count) {}
            @Override public void entry(int scan, Protocol.Entry entry) { found.add(entry); }
        });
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
        }
    }

    /** Waits until the writers' next spare is registered: its publication reads the head in the background. */
    private void awaitSpare() throws Exception {
        TestBounds.await("a spare", () -> layout("a").segments().stream().anyMatch(Layout.Segment::ready));
    }

    @Test public void acknowledgedWritesFromSeveralClientsAreVisibleTogether() throws IOException {
        try (var reader = elsewhere(1 << 20, defaults()); var one = client(); var two = client()) {
            assertTrue(read(reader, "a", 9).isEmpty());
            assertEquals(1, one.write("a", write("01", 5, "aa")).rows());
            assertEquals(1, two.write("a", write("02", 5, "bb")).rows());
            assertEquals(List.of(new Protocol.Entry("01", 5, "aa"), new Protocol.Entry("02", 5, "bb")),
                    read(reader, "a", 9));
        }
    }

    @Test public void eachAcknowledgedWriteIsVisibleAcrossNewlyActivatedSegments() throws Exception {
        try (var reader = elsewhere(1 << 20, defaults()); var writer = client(64 * 1024, defaults())) {
            assertTrue(read(reader, "a", 9).isEmpty());
            int written = 0;
            while (writer.stats().rotations() < 3) {
                assertTrue("no rotation", written < 400);
                String key = String.format("%04x", ++written), value = "ab".repeat(1000);
                assertEquals(1, writer.write("a", write(key, 5, value)).rows());
                assertEquals(List.of(new Protocol.Entry(key, 5, value)), read(reader, "a", 9, point(key)));
            }
            assertEquals(written, read(reader, "a", 9).size());
        }
    }

    @Test public void acknowledgedVersionsAndTombstonesKeepTheirReadTimestampMeaning() throws IOException {
        try (var writer = client(); var reader = elsewhere(1 << 20, defaults())) {
            writer.write("a", write("01", 20, "bb"));
            writer.write("a", write("01", 10, "aa"));
            writer.write("a", write("01", 30, null));
            writer.write("a", write("01", 40, "cc"));
            assertEquals(List.of(), read(reader, "a", 9));
            assertEquals(List.of(new Protocol.Entry("01", 10, "aa")), read(reader, "a", 19));
            assertEquals(List.of(new Protocol.Entry("01", 20, "bb")), read(reader, "a", 29));
            assertEquals(List.of(), read(reader, "a", 39));
            assertEquals(List.of(new Protocol.Entry("01", 40, "cc")), read(reader, "a", 40));
        }
    }

    @Test public void successiveReadsReuseAYoungLayout() throws Exception {
        try (var writer = client(); var reader = client()) {
            writer.write("a", write("01", 5, "aa"));
            awaitSpare();
            long heads = store.heads;
            for (int i = 0; i < 3; i++) read(reader, "a", 9);
            assertEquals(heads, store.heads);
        }
    }

    @Test public void aReadPastItsDeadlineFails() throws IOException {
        var reads = new ReliveClientConfig.Reads("adaptive", "direct", 1_000, 900_000, 5_000, defaults().layoutCacheBytes());
        try (var writer = client(); var reader = client(1 << 20, reads)) {
            for (int i = 0; i < 300; i++) writer.write("a", write(String.format("%04d", i), 5, "aa"));
            try {
                reader.stream("a", new Protocol.Read(9, List.of(new Protocol.Scan(null, false, null, false, false, 0))),
                        new ReliveClient.ReadSink() {
                            @Override public void begin(long readTs, int count) {}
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

    @Test public void aRecordWhoseForceFailedIsNotReadLocallyOrBeyondThePublishedSeal() throws Exception {
        try (var writer = client(); var reader = client()) {
            writer.write("a", write("01", 5, "aa"));
            var segment = layout("a").segments().stream().filter(Layout.Segment::active).findFirst().orElseThrow().id();
            ForceChannel.beforeForce(writer, "a", () -> { throw new IOException("injected force failure"); });
            try {
                writer.write("a", write("02", 5, "bb"));
                fail("the force failed");
            } catch (IOException expected) { /* outcome unknown */ }
            // In this process the writer's durable end excludes it at once.
            assertEquals(List.of(new Protocol.Entry("01", 5, "aa")), read(reader, "a", 9));
            // Once the seal at the last durable length is published, readers elsewhere exclude it too.
            TestBounds.await("the seal", () -> layout("a").segment(segment).sealed());
            forgetWriters("a");
            try (var external = elsewhere(1 << 20, defaults())) {
                assertEquals(List.of(new Protocol.Entry("01", 5, "aa")), read(external, "a", 9));
            }
        }
    }

    /** A view first opened on an ACTIVE segment obeys its final length once a later layout shows the seal. */
    @Test public void aCachedActiveViewRespectsThePublishedSealAfterForceFailure() throws Exception {
        try (var writer = client(); var reader = elsewhere(1 << 20, defaults())) {
            writer.write("a", write("01", 5, "aa"));
            var segment = layout("a").segments().stream().filter(Layout.Segment::active).findFirst().orElseThrow().id();
            forgetWriters("a");
            assertEquals(1, read(reader, "a", 9).size());
            ForceChannel.beforeForce(writer, "a", () -> { throw new IOException("injected force failure"); });
            try {
                writer.write("a", write("02", 5, "bb"));
                fail("the force failed");
            } catch (IOException expected) { /* outcome unknown */ }
            TestBounds.await("the seal", () -> layout("a").segment(segment).sealed());
            // A new layout establishes the final bound in the process-shared segment view.
            try (var current = elsewhere(1 << 20, defaults())) {
                assertEquals(List.of(new Protocol.Entry("01", 5, "aa")), read(current, "a", 9));
            }
            assertEquals(List.of(new Protocol.Entry("01", 5, "aa")), read(reader, "a", 9));
        }
    }

    @Test public void sameMountReadersUseThePageCacheForWritersOnTheirSuperblock() throws IOException {
        org.junit.Assume.assumeTrue("cached sizes need the native library", NativeIo.available());
        var reads = new ReliveClientConfig.Reads("adaptive", "page_cache", 600_000, 900_000, 5_000, defaults().layoutCacheBytes());
        try (var writer = client(); var reader = client(1 << 20, reads)) {
            writer.write("a", write("01", 5, "aa"));
            var segment = layout("a").segments().stream().filter(Layout.Segment::active).findFirst().orElseThrow();
            var mount = ReliveClient.mount(temporary.getRoot().toPath().resolve(store.catalog("demo").orElseThrow().storageId().toString()));
            assertNotNull(mount);
            assertTrue(segment.owner(), segment.owner().endsWith("@" + mount));
            forgetWriters("a");
            long before = ProcessMetrics.tailSameMount.sum();
            assertEquals(List.of(new Protocol.Entry("01", 5, "aa")), read(reader, "a", 9));
            assertTrue(ProcessMetrics.tailSameMount.sum() > before);
        }
    }

    @Test public void byDefaultOtherProcessesWritersAreReadUncachedEvenOnTheSameMount() throws IOException {
        org.junit.Assume.assumeTrue("exact uncached reads need the native library", NativeIo.available());
        try (var writer = client(); var reader = client()) {
            writer.write("a", write("01", 5, "aa"));
            forgetWriters("a");
            long sameMount = ProcessMetrics.tailSameMount.sum(), direct = ProcessMetrics.tailDirectExact.sum();
            assertEquals(List.of(new Protocol.Entry("01", 5, "aa")), read(reader, "a", 9));
            assertEquals(sameMount, ProcessMetrics.tailSameMount.sum());
            assertTrue(ProcessMetrics.tailDirectExact.sum() > direct);
        }
    }
}
