package org.relive;

import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Path;
import java.util.List;

import static org.junit.Assert.*;

public class VersionReadTest {
    @Rule public TemporaryFolder temporary = new TemporaryFolder();
    private final MemoryMetaStore store = new MemoryMetaStore();
    private ReliveClientConfig config;
    private Path directory;

    @Before public void initialize() throws IOException {
        var database = new ReliveClientConfig.Database("dynamodb", "unused", "ns", URI.create("http://127.0.0.1:1"),
                "us-east-1", null, null, null, 2000, 2);
        config = new ReliveClientConfig(temporary.getRoot().toPath(), "demo", List.of("a"), database, 12, 500,
                SegmentFormat.MAX_PAYLOAD_BYTES, 1 << 20, ReliveClientConfig.DEFAULT_SEGMENT_ROWS, 30_000,
                64 << 20, 256 * 1024, null, ReliveClientConfig.Maintenance.DEFAULTS);
        directory = config.cfsRoot().resolve(ReliveClient.initialize(config, store).storageId().toString());
    }

    private void seal(Protocol.Mutation... rows) throws IOException {
        try (var writer = new SealedFixtureWriter(directory, store, new MetaStore.Shard("demo", "a"), 1 << 20)) {
            writer.write(List.of(rows));
        }
    }

    @Test public void selectsStoredTimestampAndDistinguishesDeletionAbsenceAndEmptyValue() throws IOException {
        seal(new Protocol.Mutation("01", 10, "aa"), new Protocol.Mutation("01", 30, ""));
        seal(new Protocol.Mutation("01", 20, null));
        try (var reader = ReliveClient.openExisting(config, store, true)) {
            assertNull(reader.readVersion("a", "02", Long.MAX_VALUE));
            assertNull(reader.readVersion("a", "01", 9));
            assertEquals(new Protocol.Entry("01", 10, "aa"), reader.readVersion("a", "01", 19));
            assertEquals(new Protocol.Entry("01", 20, null), reader.readVersion("a", "01", 20));
            assertEquals(new Protocol.Entry("01", 20, null), reader.readVersion("a", "01", 29));
            assertEquals(new Protocol.Entry("01", 30, ""), reader.readVersion("a", "01", Long.MAX_VALUE));
            assertEquals(6, reader.stats().queries());
            assertEquals(4L, reader.stats().reads().get("rows_returned").longValue());
        }
    }

    @Test public void pointStreamStillOmitsTombstones() throws IOException {
        seal(new Protocol.Mutation("01", 0, null), new Protocol.Mutation("02", 0, "bb"));
        try (var reader = ReliveClient.openExisting(config, store, true)) {
            assertEquals(new Protocol.Entry("01", 0, null), reader.readVersion("a", "01", 0));
            var scans = List.of(new Protocol.Scan("01", true, "01", true, false, 1),
                    new Protocol.Scan("02", true, "02", true, false, 1));
            reader.stream("a", new Protocol.Read(1, scans), new ReliveClient.ReadSink() {
                @Override public void begin(long ts, int count) {
                    assertEquals(1, ts);
                    assertEquals(2, count);
                }
                @Override public void entry(int scan, Protocol.Entry entry) {
                    assertEquals(1, scan);
                    assertEquals(new Protocol.Entry("02", 0, "bb"), entry);
                }
            });
            assertEquals(2L, reader.stats().reads().get("rows_returned").longValue());
        }
    }

    @Test public void conflictingSourcesFailTheRead() throws IOException {
        seal(new Protocol.Mutation("01", 7, null));
        seal(new Protocol.Mutation("01", 7, "aa"));
        try (var reader = ReliveClient.openExisting(config, store, true)) {
            var failure = assertThrows(IOException.class, () -> reader.readVersion("a", "01", 8));
            assertTrue(failure.getMessage().contains("Conflicting values"));
        }
    }

    @Test public void rejectsInvalidPointRequests() throws IOException {
        try (var reader = ReliveClient.openExisting(config, store, true)) {
            assertThrows(IllegalArgumentException.class, () -> reader.readVersion("b", "01", 0));
            assertThrows(IllegalArgumentException.class, () -> reader.readVersion("a", null, 0));
            assertThrows(IllegalArgumentException.class, () -> reader.readVersion("a", "", 0));
            assertThrows(IllegalArgumentException.class, () -> reader.readVersion("a", "AB", 0));
            assertThrows(IllegalArgumentException.class, () -> reader.readVersion("a", "01", -1));
            assertEquals(0, reader.stats().queries());
        }
    }

    @Test public void pointReadSkipsOlderSealedSegmentsWhenActiveSegmentHasNewerVersion() throws IOException {
        seal(new Protocol.Mutation("01", 1, "aa"), new Protocol.Mutation("05", 1, "bb"));
        seal(new Protocol.Mutation("02", 1, "cc"), new Protocol.Mutation("06", 1, "dd"));
        seal(new Protocol.Mutation("03", 1, "ee"), new Protocol.Mutation("07", 1, "ff"));
        try (var writer = ReliveClient.openExisting(config, store, false);
             var reader = ReliveClient.openExisting(config, store, true)) {
            writer.write("a", new Protocol.Write(List.of(new Protocol.Mutation("04", 2, "22"))));
            // Fresh point read at ts=2 finds exact version in ACTIVE segment (2 > sealed maxTs=1): 0 sealed loads!
            assertEquals(new Protocol.Entry("04", 2, "22"), reader.readVersion("a", "04", 2));
            assertEquals(0L, reader.stats().reads().get("accessed_sealed").longValue());
            // Reading an unmodified baseline key falls through to sealed segments normally.
            assertEquals(new Protocol.Entry("01", 1, "aa"), reader.readVersion("a", "01", 2));
            assertTrue(reader.stats().reads().get("accessed_sealed") > 0);
            // Same-timestamp conflict between ACTIVE and SEALED (both maxTs=1) is still detected.
            writer.write("a", new Protocol.Write(List.of(new Protocol.Mutation("02", 1, "99"))));
            var conflict = assertThrows(IOException.class, () -> reader.readVersion("a", "02", 2));
            assertTrue(conflict.getMessage().contains("Conflicting values"));
        }
    }

    @Test public void pointReadSkipsOlderColdSealedSegmentsWhenCachedNewerSealedSatisfiesQuery() throws IOException {
        // Fresh store with sealed #1 [01..09] maxTs=1 (cold) and sealed #2 [05..ff] maxTs=5 (warmed via key "fe").
        var freshStore = new MemoryMetaStore();
        var freshDir = config.cfsRoot().resolve(ReliveClient.initialize(config, freshStore).storageId().toString());
        try (var w1 = new SealedFixtureWriter(freshDir, freshStore, new MetaStore.Shard("demo", "a"), 1 << 20)) {
            w1.write(List.of(new Protocol.Mutation("01", 1, "aa"), new Protocol.Mutation("09", 1, "bb")));
        }
        try (var w2 = new SealedFixtureWriter(freshDir, freshStore, new MetaStore.Shard("demo", "a"), 1 << 20)) {
            w2.write(List.of(new Protocol.Mutation("05", 5, "55"), new Protocol.Mutation("fe", 5, "ee")));
        }
        try (var reader = ReliveClient.openExisting(config, freshStore, true)) {
            // Warm ONLY sealed #2 via key "fe" (outside sealed #1 [01..09]).
            assertEquals(new Protocol.Entry("fe", 5, "ee"), reader.readVersion("a", "fe", 6));
            assertEquals(1L, reader.stats().reads().get("accessed_sealed").longValue());
            // Query "05" at ts=6 (overlaps BOTH sealed #1 and sealed #2): cached sealed #2 returns ts=5 > sealed #1 maxTs=1,
            // so cold sealed #1 is never loaded (+1 accessed_sealed for sealed #2, not +2).
            assertEquals(new Protocol.Entry("05", 5, "55"), reader.readVersion("a", "05", 6));
            assertEquals(2L, reader.stats().reads().get("accessed_sealed").longValue());
        }
    }

    @Test public void tombstoneInActivePrunesOlderSealedAndStillDetectsSameTimestampConflict() throws IOException {
        seal(new Protocol.Mutation("01", 1, "aa"), new Protocol.Mutation("09", 1, "bb"));
        try (var writer = ReliveClient.openExisting(config, store, false);
             var reader = ReliveClient.openExisting(config, store, true)) {
            writer.write("a", new Protocol.Write(List.of(new Protocol.Mutation("05", 2, null))));
            assertEquals(new Protocol.Entry("05", 2, null), reader.readVersion("a", "05", 2));
            assertEquals(0L, reader.stats().reads().get("accessed_sealed").longValue());
            // Same-timestamp tombstone vs value conflict between ACTIVE and SEALED must still fail.
            writer.write("a", new Protocol.Write(List.of(new Protocol.Mutation("01", 1, null))));
            var conflict = assertThrows(IOException.class, () -> reader.readVersion("a", "01", 2));
            assertTrue(conflict.getMessage().contains("Conflicting values"));
        }
    }

    @Test public void multiScanPointReadDeduplicatesSharedSealedAccessAndHandlesCachedUnloadedSeal() throws IOException {
        // Seed sealed #1 [01..09] maxTs=1 and active->sealed #2 [01..09] maxTs=3 whose SegmentView is cached while active.
        seal(new Protocol.Mutation("01", 1, "aa"), new Protocol.Mutation("09", 1, "bb"));
        try (var writer = ReliveClient.openExisting(config, store, false);
             var reader = ReliveClient.openExisting(config, store, true)) {
            writer.write("a", new Protocol.Write(List.of(new Protocol.Mutation("05", 3, "33"))));
            // Warm the active segment into ReadCache before closing writer seals it.
            assertEquals(new Protocol.Entry("05", 3, "33"), reader.readVersion("a", "05", 3));
            writer.close();
            // Force fresh layout so the previously active segment is now SEALED (cached in ReadCache with loadedThrough==false).
            var refresh = new LayoutReader(store, new MetaStore.Shard("demo", "a"), 12, IoExecutor.POOL, new ClientMetrics(),
                    new LayoutCache.Scope(store.location(), "demo", store.catalog("demo").orElseThrow().storageId(), "a"));
            try { refresh.fresh(); } finally { refresh.close(); }
            long beforeSealed = reader.stats().reads().get("accessed_sealed");
            // Multi-scan read: scan 0 asks for "05" (needs newly sealed #2), scan 1 asks for "01" (needs both #1 and #2).
            var found = new java.util.TreeMap<String, Protocol.Entry>();
            reader.stream("a", new Protocol.Read(4, List.of(
                    new Protocol.Scan("05", true, "05", true, false, 1),
                    new Protocol.Scan("01", true, "01", true, false, 1))), new ReliveClient.ReadSink() {
                @Override public void begin(long ts, int scans) {}
                @Override public void entry(int scan, Protocol.Entry entry) { found.put(entry.key(), entry); }
            });
            assertEquals(new Protocol.Entry("05", 3, "33"), found.get("05"));
            assertEquals(new Protocol.Entry("01", 1, "aa"), found.get("01"));
            // Two distinct sealed segments loaded once each despite being shared by 2 scans.
            assertEquals(beforeSealed + 2L, reader.stats().reads().get("accessed_sealed").longValue());
        }
    }

    @Test public void pinIfPresentRespectsEvictionAndDoesNotInsertMissingSlots() throws Exception {
        var cache = new ReadCache(1024);
        assertNull(cache.pinIfPresent("missing", ReadCache.Resource.class));
        assertEquals(0L, ((Number) cache.snapshot().get("open_resources")).longValue());
        var closed = new java.util.concurrent.atomic.AtomicBoolean();
        ReadCache.Resource res = new ReadCache.Resource() {
            @Override public ReadCache.Kind kind() { return ReadCache.Kind.SEALED_SEGMENT; }
            @Override public long weight() { return 2048; }
            @Override public void close() { closed.set(true); }
        };
        try (var p1 = cache.pin("k", ReadCache.Resource.class, () -> res);
             var p2 = cache.pinIfPresent("k", ReadCache.Resource.class)) {
            assertNotNull(p2);
            assertSame(p1.get(), p2.get());
            // Closing a separate pin triggers trim() while p1/p2 hold "k".
            try (var ignored = cache.pin("other", ReadCache.Resource.class, () -> new ReadCache.Resource() {
                @Override public ReadCache.Kind kind() { return ReadCache.Kind.SEALED_SEGMENT; }
                @Override public long weight() { return 64; }
                @Override public void close() {}
            })) {}
            assertFalse("pinned resource must not be evicted", closed.get());
        }
        Thread.sleep(65);
        // Trigger trim() after the 50 ms trim interval once all pins on "k" are released.
        try (var ignored = cache.pin("trigger", ReadCache.Resource.class, () -> new ReadCache.Resource() {
            @Override public ReadCache.Kind kind() { return ReadCache.Kind.SEALED_SEGMENT; }
            @Override public long weight() { return 64; }
            @Override public void close() {}
        })) {}
        assertTrue("unpinned over-budget resource must be evicted", closed.get());
        assertNull("evicted slot must return null from pinIfPresent", cache.pinIfPresent("k", ReadCache.Resource.class));
    }
}
