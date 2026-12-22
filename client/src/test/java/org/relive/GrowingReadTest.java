package org.relive;

import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.*;

/** Reader fixtures advance metadata and durable files independently, including an already eligible READY spare. */
public class GrowingReadTest {
    @Rule public TemporaryFolder temporary = new TemporaryFolder();
    private final MemoryMetaStore store = new MemoryMetaStore();
    private final MemoryObjectStore objects = new MemoryObjectStore();
    private final MetaStore.Shard shard = new MetaStore.Shard("demo", "a");
    private UUID storage;
    private Path directory;

    @Before public void initialize() throws IOException {
        storage = ReliveClient.initialize(config(ReliveClientConfig.Reads.DEFAULTS), store).storageId();
        directory = temporary.getRoot().toPath().resolve(storage.toString());
    }

    private ReliveClientConfig config(ReliveClientConfig.Reads reads) {
        var database = new ReliveClientConfig.Database("dynamodb", "unused", "ns", URI.create("http://127.0.0.1:1"),
                "us-east-1", null, null, null, 2000, 2);
        var maintenance = new ReliveClientConfig.Maintenance(1, 1L << 40, 1L << 40, 1L << 30,
                4, 1L << 20, 1, 1L << 40, 1L << 30, 1_000_000, 1_000_000, 60_000, 60_000, 0);
        return new ReliveClientConfig(temporary.getRoot().toPath(), "demo", List.of("a"), database, 12, 100,
                SegmentFormat.MAX_PAYLOAD_BYTES, 1 << 20, 1_000_000, 30_000, 64 << 20, 256 * 1024,
                null, maintenance, reads);
    }

    private LayoutReader observer() {
        return new LayoutReader(store, shard, 12, IoExecutor.POOL, new ClientMetrics(),
                new LayoutCache.Scope(store.location(), "demo", storage, "a"));
    }

    private SegmentWriter ready(String owner) throws IOException {
        var writer = SegmentWriter.create(directory, UUID.randomUUID(),
                new SegmentWriter.Registration(storage, "demo", "a", owner));
        store.land(shard, new LayoutEvent.Ready(UUID.randomUUID(), writer.id(), owner, 1));
        return writer;
    }

    private void activate(SegmentWriter writer, String owner) {
        store.land(shard, new LayoutEvent.Rotate(UUID.randomUUID(), owner, List.of(), writer.id(), 2));
        writer.activated();
    }

    private static void append(SegmentWriter writer, long ts, String value) throws IOException {
        var rows = List.of(new SortedRun.Row("01", ts, value));
        writer.append(SegmentFormat.encode(rows), 1, ts, ts, "01", "01", new ClientMetrics());
    }

    private static List<Protocol.Entry> read(ReliveClient reader, long ts) throws IOException {
        var found = new ArrayList<Protocol.Entry>();
        reader.stream("a", new Protocol.Read(ts, List.of(new Protocol.Scan("01", true, "01", true, false, 1))),
                new ReliveClient.ReadSink() {
                    @Override public void begin(long timestamp, int scans) {}
                    @Override public void entry(int scan, Protocol.Entry entry) { found.add(entry); }
                });
        return found;
    }
    /** These cases observe the read path with production bounds and a client that primes no segment. */
    @Test public void aHeadStartedAfterTheQuerySkipsReadyButItsCachedLayoutMustTailIt() throws Exception {
        try (var writer = ready("fixture"); var reader = ReliveClient.openExisting(config(ReliveClientConfig.Reads.DEFAULTS), store, true)) {
            assertTrue(read(reader, 20).isEmpty());
            assertEquals(1L, reader.stats().reads().get("ready_skipped_fresh_layout").longValue());
            assertTrue(read(reader, 20).isEmpty());
            assertEquals("the cached head predates the second query", 1L,
                    reader.stats().reads().get("ready_skipped_fresh_layout").longValue());
            assertEquals("a cold entry has no absence evidence", 0L,
                    reader.stats().reads().get("ready_skipped_absence").longValue());
            assertEquals(1L, reader.stats().reads().get("accessed_ready").longValue());
        }
    }

    @Test public void anEmptyReadyTailIsReadAgainAfterActivationAndAcknowledgement() throws Exception {
        try (var writer = ready("fixture"); var reader = ReliveClient.openExisting(config(ReliveClientConfig.Reads.DEFAULTS), store, true)) {
            var observer = observer();
            try {
                var cached = observer.freshSnapshot();
                assertFalse(cached.absentAt(writer.id()).isPresent());
                assertTrue(read(reader, 20).isEmpty());
                assertEquals("the first query must actually read the empty READY tail", 1L,
                        reader.stats().reads().get("accessed_ready").longValue());
                activate(writer, "fixture");
                append(writer, 10, "aa");
                append(writer, 20, "bb");
                append(writer, 30, null);
                assertEquals(List.of(new Protocol.Entry("01", 10, "aa")), read(reader, 19));
                assertEquals(List.of(new Protocol.Entry("01", 20, "bb")), read(reader, 29));
                assertEquals(List.of(), read(reader, 30));
                assertSame("the reads used the cached READY layout", cached.layout, observer.cachedSnapshot().layout);
            } finally { observer.close(); }
        }
    }

    @Test public void aRecentAbsenceSkipsReadyEvenWhenItsHeadPredatesTheQuery() throws Exception {
        try (var reader = ReliveClient.openExisting(config(ReliveClientConfig.Reads.DEFAULTS), store, true)) {
            var observer = observer();
            try {
                long absent = observer.freshSnapshot().headStarted;
                try (var writer = ready("fixture")) {
                    var included = observer.freshSnapshot();
                    assertEquals(absent, included.absentAt(writer.id()).orElseThrow());
                    assertTrue(read(reader, 20).isEmpty());
                    assertEquals(1L, reader.stats().reads().get("ready_skipped_absence").longValue());
                    assertEquals(0L, reader.stats().reads().get("ready_skipped_fresh_layout").longValue());
                    assertEquals(0L, reader.stats().reads().get("accessed_ready").longValue());
                }
            } finally { observer.close(); }
        }
    }

    @Test public void activeSegmentsAreReadDespiteRecentAbsenceEvidence() throws Exception {
        try (var reader = ReliveClient.openExisting(config(ReliveClientConfig.Reads.DEFAULTS), store, true)) {
            var observer = observer();
            try {
                long absent = observer.freshSnapshot().headStarted;
                try (var writer = ready("fixture")) {
                    activate(writer, "fixture");
                    append(writer, 10, "aa");
                    var included = observer.freshSnapshot();
                    assertEquals(absent, included.absentAt(writer.id()).orElseThrow());
                    assertTrue(included.layout.segment(writer.id()).active());
                    assertEquals(List.of(new Protocol.Entry("01", 10, "aa")), read(reader, 10));
                    assertEquals(1L, reader.stats().reads().get("accessed_active").longValue());
                    assertEquals(0L, reader.stats().reads().get("ready_skipped_absence").longValue());
                }
            } finally { observer.close(); }
        }
    }

    @Test public void anOldAbsenceDoesNotSkipReadyOnAnyTailPath() throws Exception {
        int version = 0;
        for (String path : List.of("local", "direct", "page_cache", "uncached")) {
            if (path.equals("page_cache") && !NativeIo.available()) continue;
            long ts = ++version;
            String value = String.format("%02x", version);
            // Separate entries model independent reader processes while keeping the same storage.
            store.location = UUID.randomUUID();
            var reads = new ReliveClientConfig.Reads(path.equals("uncached") ? path : "adaptive", path.equals("page_cache") ? path : "direct",
                    600_000, 900_000, 5_000, ReliveClientConfig.Reads.DEFAULTS.layoutCacheBytes());
            try (var reader = ReliveClient.openExisting(config(reads), store, true)) {
                var observer = observer();
                try {
                    var before = Layout.EMPTY;
                    for (var event : store.events(shard, 0, store.head(shard).generation())) before = before.apply(event);
                    // The authoritative observation predates the test's current cache lifetime.
                    observer.entry().published(before, System.nanoTime() - TimeUnit.MILLISECONDS.toNanos(5_100));
                    String owner = "fixture-" + UUID.randomUUID() + "@" + ReliveClient.mount(directory);
                    try (var writer = ready(owner)) {
                        var included = observer.freshSnapshot();
                        activate(writer, owner);
                        append(writer, ts, value);
                        if (!path.equals("local")) LocalSegments.forget(storage, writer.id());
                        long tails = tailReads(path);
                        // Each path writes a newer, different value: older ACTIVE files cannot hide a skipped READY.
                        assertEquals(path, List.of(new Protocol.Entry("01", ts, value)), read(reader, ts));
                        assertEquals(path, 1L, reader.stats().reads().get("accessed_ready").longValue());
                        assertEquals(path, 0L, reader.stats().reads().get("ready_skipped_fresh_layout").longValue());
                        assertEquals(path, 0L, reader.stats().reads().get("ready_skipped_absence").longValue());
                        assertTrue(path + " must use its selected I/O path", tailReads(path) > tails);
                        assertTrue(included.layout.segment(writer.id()).ready());
                        assertSame("the query must keep the READY layout", included.layout, observer.cachedSnapshot().layout);
                    }
                } finally { observer.close(); }
            }
        }
    }

    @Test public void aCachedLayoutCannotTrustAnEndShorterThanAKnownSeal() throws Exception {
        var cfg = config(ReliveClientConfig.Reads.DEFAULTS);
        try (var prior = SegmentWriter.create(directory, UUID.randomUUID());
             var spare = SegmentWriter.create(directory, UUID.randomUUID())) {
            store.land(shard, new LayoutEvent.Ready(UUID.randomUUID(), prior.id(), "remote", 1));
            activate(prior, "remote");
            append(prior, 1, "aa");
            long firstEnd = prior.durable();
            store.land(shard, new LayoutEvent.Ready(UUID.randomUUID(), spare.id(), "remote", 3));
            var observer = observer();
            try (var cached = ReliveClient.openExisting(cfg, store, objects, true)) {
                var old = observer.freshSnapshot();
                assertEquals(new Protocol.Entry("01", 1, "aa"), cached.readVersion("a", "01", 1));
                append(prior, 2, "bb");
                store.land(shard, new LayoutEvent.Rotate(UUID.randomUUID(), "remote", List.of(prior.sealed()), spare.id(), 4));
                spare.activated();
                append(spare, 3, null);

                // The new metadata scope learns the seal. Both scopes share the same segment view.
                store.location = UUID.randomUUID();
                var path = SegmentWriter.path(directory, prior.id());
                var original = java.nio.file.Files.readAllBytes(path);
                try (var file = new java.io.RandomAccessFile(path.toFile(), "rw");
                     var fresh = ReliveClient.openExisting(cfg, store, objects, true)) {
                    file.setLength(firstEnd);
                    file.getChannel().force(true);
                    assertThrows(IOException.class, () -> fresh.readVersion("a", "01", 2));
                    assertSame(old.layout, observer.cachedSnapshot().layout);
                    assertThrows(IOException.class, () -> cached.readVersion("a", "01", 3));
                    assertThrows(IOException.class, () -> read(cached, 2));
                    file.seek(firstEnd);
                    file.write(original, (int) firstEnd, original.length - (int) firstEnd);
                    file.getChannel().force(true);
                    assertEquals(new Protocol.Entry("01", 3, null), cached.readVersion("a", "01", 3));
                    assertTrue(read(cached, 3).isEmpty());
                    assertEquals(List.of(new Protocol.Entry("01", 2, "bb")), read(cached, 2));
                    assertSame(old.layout, observer.cachedSnapshot().layout);
                }
            } finally { observer.close(); }
        }
    }
    private static long tailReads(String path) {
        return switch (path) {
            case "local" -> ProcessMetrics.tailLocal.sum();
            case "page_cache" -> ProcessMetrics.tailSameMount.sum();
            case "uncached" -> ProcessMetrics.tailDirectAligned.sum();
            default -> ProcessMetrics.tailDirectExact.sum() + ProcessMetrics.tailDirectAligned.sum();
        };
    }

    @Test public void absenceEvidenceExpiresAtTheExactMaximumAge() {
        var id = UUID.randomUUID();
        var layout = Layout.EMPTY.apply(new LayoutEvent.Ready(UUID.randomUUID(), id, "fixture", 1));
        long absent = 1000, age = TimeUnit.MILLISECONDS.toNanos(MetaStore.LAYOUT_MAX_AGE_MS);
        var snapshot = new LayoutCache.Snapshot(layout, absent + age, java.util.Map.of(id, absent));
        assertTrue(snapshot.recentlyAbsent(id, absent + age - 1));
        assertFalse("the strict absence bound ends at equality", snapshot.recentlyAbsent(id, absent + age));
        assertFalse(snapshot.recentlyAbsent(id, absent + age + 1));
        assertFalse("an unknown absence is never inferred from the current head",
                new LayoutCache.Snapshot(layout, absent + age, java.util.Map.of()).recentlyAbsent(id, absent + age - 1));
    }

    @Test public void aCachedLayoutCanOmitARegisteredSpareBeforeItCanTakeWrites() throws Exception {
        try (var reader = ReliveClient.openExisting(config(ReliveClientConfig.Reads.DEFAULTS), store, true)) {
            assertTrue(read(reader, 20).isEmpty());
            long heads = store.heads;
            try (var writer = ready("fixture")) {
                assertTrue(read(reader, 20).isEmpty());
                assertEquals(heads, store.heads);
                assertEquals(SegmentFormat.HEADER_BYTES, writer.durable());
            }
        }
    }

    @Test public void readyThroughFlushWithinOneCacheLifetimePreservesAllVersions() throws Exception {
        var config = config(ReliveClientConfig.Reads.DEFAULTS);
        try (var writer = ready("fixture"); var reader = ReliveClient.openExisting(config, store, objects, true)) {
            var observer = observer();
            try {
                var old = observer.freshSnapshot();
                activate(writer, "fixture");
                append(writer, 10, "aa");
                append(writer, 20, "bb");
                store.land(shard, new LayoutEvent.Seal(UUID.randomUUID(), "fixture", List.of(writer.sealed()), 3));
                var report = Maintenance.runOnce(config,
                        new Maintenance.Options(List.of(), temporary.getRoot().toPath(), true, false, false), store, objects).get(0);
                assertNull(report.failure());
                assertFalse(report.tasks().isEmpty());
                assertTrue(System.nanoTime() - old.headStarted < TimeUnit.SECONDS.toNanos(5));
                assertSame(old.layout, observer.cachedSnapshot().layout);
                assertEquals(List.of(new Protocol.Entry("01", 10, "aa")), read(reader, 19));
                assertEquals(List.of(new Protocol.Entry("01", 20, "bb")), read(reader, 20));
                assertEquals("the old layout reads the segment as READY", 2L,
                        reader.stats().reads().get("accessed_ready").longValue());
                assertEquals(0L, reader.stats().reads().get("accessed_level0").longValue());
                assertNull(observer.fresh().segment(writer.id()));
                assertEquals(List.of(new Protocol.Entry("01", 10, "aa")), read(reader, 19));
                assertEquals(List.of(new Protocol.Entry("01", 20, "bb")), read(reader, 20));
                assertTrue("the refreshed layout reads the replacement SST", reader.stats().reads().get("accessed_level0") > 0);
            } finally { observer.close(); }
        }
    }
}
