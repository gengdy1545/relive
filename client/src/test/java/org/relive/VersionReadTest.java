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

    @Test public void oversizedSealedBacklogStreamsOlderSegmentsWithoutEvictingSstOrBlowingBudget() throws Exception {
        var freshStore = new MemoryMetaStore();
        var freshObjects = new MemoryObjectStore();
        var freshRoot = temporary.newFolder("backlog-stream").toPath();
        var database = new ReliveClientConfig.Database("dynamodb", "unused", "ns", URI.create("http://127.0.0.1:1"),
                "us-east-1", null, null, null, 2000, 2);
        // Dedicated 4 MiB cache -> sealedShare = 1 MiB.
        var cache = new ReadCache(4L << 20);
        var flushNow = new ReliveClientConfig.Maintenance(1, 1L << 40, 1L << 40, 1L << 30, 4, 1L << 20,
                100, 1L << 40, 1L << 30, 1 << 16, 1_000_000, 60_000, 60_000, 0);
        var smallConfig = new ReliveClientConfig(freshRoot, "demo", List.of("a"), database, 12, 500,
                SegmentFormat.MAX_PAYLOAD_BYTES, 1 << 20, ReliveClientConfig.DEFAULT_SEGMENT_ROWS, 30_000,
                16L << 20, 256 * 1024, null, flushNow);
        var freshDir = freshRoot.resolve(ReliveClient.initialize(smallConfig, freshStore).storageId().toString());
        var shard = new MetaStore.Shard("demo", "a");

        // Seed 1 L0 SST (warmed into ReadCache) + 10 large sealed segments (~400 KiB raw / ~430 KiB est each -> 4.3 MiB > 1 MiB cap!).
        String pad = "ab".repeat(2000);
        try (var w = new SealedFixtureWriter(freshDir, freshStore, shard, 1 << 20)) {
            w.write(List.of(new Protocol.Mutation("0000", 1, "aa"), new Protocol.Mutation("ffff", 1, "ff")));
        }
        assertNull(Maintenance.runOnce(smallConfig,
                new Maintenance.Options(List.of(), temporary.newFolder("backlog-tmp").toPath(), true, false, false),
                freshStore, freshObjects).get(0).failure());

        for (int s = 1; s <= 10; s++) {
            var rows = new java.util.ArrayList<Protocol.Mutation>();
            rows.add(new Protocol.Mutation("0001", s + 1L, pad));
            for (int j = 0; j < 180; j++) {
                rows.add(new Protocol.Mutation(String.format("%02x%04x", s, j), s + 1L, pad));
            }
            rows.add(new Protocol.Mutation("fffe", s + 1L, pad));
            try (var w = new SealedFixtureWriter(freshDir, freshStore, shard, 16 << 20)) {
                w.write(rows);
            }
        }

        long sstEvictBefore = ProcessMetrics.sstEvictions.sum();
        long blkEvictBefore = ProcessMetrics.blockEvictions.sum();
        long streamBefore = ProcessMetrics.sealedStreamScans.sum();
        long activeRebuildBefore = ProcessMetrics.activeRebuilds.sum();

        try (var reader = ReliveClient.openExisting(smallConfig, freshStore, freshObjects, true, cache, false)) {
            // Warm the L0 SST first.
            assertEquals(new Protocol.Entry("0000", 1, "aa"), reader.readVersion("a", "0000", 100));
            // Query a key present ONLY in the oldest sealed segment (#1) — must stream older segments cleanly!
            assertEquals(new Protocol.Entry("010005", 2, pad), reader.readVersion("a", "010005", 100));
            // Query an absent key overlapping all 10 sealed segments — must check all without blowing ReadCache!
            assertNull(reader.readVersion("a", "555555", 100));
            // Query a key in the newest sealed segment (#10) — hits Wave 1 / cached newest prefix!
            assertEquals(new Protocol.Entry("0a0005", 11, pad), reader.readVersion("a", "0a0005", 100));
        }

        assertTrue("older backlog segments must use SealedPointScanner streaming fallback",
                ProcessMetrics.sealedStreamScans.sum() > streamBefore);
        assertEquals("zero SST evictions under oversized sealed backlog", sstEvictBefore, ProcessMetrics.sstEvictions.sum());
        assertEquals("zero block evictions under oversized sealed backlog", blkEvictBefore, ProcessMetrics.blockEvictions.sum());
        assertEquals("over_budget_max_bytes must stay 0", 0L,
                ((Number) cache.snapshot().get("over_budget_max_bytes")).longValue());
        assertEquals("sealed backlog reads must never increment active_rebuilds", activeRebuildBefore,
                ProcessMetrics.activeRebuilds.sum());
    }

    @Test public void waveEarlyStopSkipsOlderColdSealedAndStillDetectsSameTsConflict() throws Exception {
        var freshStore = new MemoryMetaStore();
        var freshRoot = temporary.newFolder("wave-early-stop").toPath();
        var database = new ReliveClientConfig.Database("dynamodb", "unused", "ns", URI.create("http://127.0.0.1:1"),
                "us-east-1", null, null, null, 2000, 2);
        var smallConfig = new ReliveClientConfig(freshRoot, "demo", List.of("a"), database, 12, 500,
                SegmentFormat.MAX_PAYLOAD_BYTES, 1 << 20, ReliveClientConfig.DEFAULT_SEGMENT_ROWS, 30_000,
                64 << 20, 256 * 1024, null, ReliveClientConfig.Maintenance.DEFAULTS);
        var freshDir = freshRoot.resolve(ReliveClient.initialize(smallConfig, freshStore).storageId().toString());
        var shard = new MetaStore.Shard("demo", "a");

        // All 3 sealed segments are COLD and overlap key "05": #1 maxTs=1, #2 maxTs=5, #3 maxTs=10.
        try (var w = new SealedFixtureWriter(freshDir, freshStore, shard, 1 << 20)) {
            w.write(List.of(new Protocol.Mutation("01", 1, "aa"), new Protocol.Mutation("09", 1, "bb")));
        }
        try (var w = new SealedFixtureWriter(freshDir, freshStore, shard, 1 << 20)) {
            w.write(List.of(new Protocol.Mutation("01", 5, "cc"), new Protocol.Mutation("05", 5, "55"),
                    new Protocol.Mutation("09", 5, "dd")));
        }
        try (var w = new SealedFixtureWriter(freshDir, freshStore, shard, 1 << 20)) {
            w.write(List.of(new Protocol.Mutation("01", 10, "ee"), new Protocol.Mutation("05", 10, "aa"),
                    new Protocol.Mutation("09", 10, "ff")));
        }
        try (var reader = ReliveClient.openExisting(smallConfig, freshStore, null, true, new ReadCache(64 << 20), false)) {
            // Wave 1 loads ONLY newest cold segment #3 (ts=10 > #2.maxTs=5), pruning #2 and #1!
            assertEquals(new Protocol.Entry("05", 10, "aa"), reader.readVersion("a", "05", 10));
            assertEquals("Wave 1 must prune older cold sealed segments",
                    1L, reader.stats().reads().get("accessed_sealed").longValue());
        }

        // Now add a conflicting ts=5 write in sealed #4 (same ts=5 as #2!) -> wave must still detect conflict!
        try (var w = new SealedFixtureWriter(freshDir, freshStore, shard, 1 << 20)) {
            w.write(List.of(new Protocol.Mutation("01", 5, "11"), new Protocol.Mutation("05", 5, "99"),
                    new Protocol.Mutation("09", 5, "22")));
        }
        try (var reader = ReliveClient.openExisting(smallConfig, freshStore, null, true, new ReadCache(64 << 20), false)) {
            var conflict = assertThrows(IOException.class, () -> reader.readVersion("a", "05", 6));
            assertTrue(conflict.getMessage().contains("Conflicting values"));
        }

        // Pre-interrupted caller must throw IOException rather than returning a silently incomplete wave answer!
        try (var reader = ReliveClient.openExisting(smallConfig, freshStore, null, true, new ReadCache(64 << 20), false)) {
            Thread.currentThread().interrupt();
            try {
                var interrupted = assertThrows(IOException.class, () -> reader.readVersion("a", "05", 10));
                assertTrue(interrupted.getMessage(), interrupted.getMessage().contains("Interrupted"));
            } finally {
                Thread.interrupted(); // clear interrupt flag for test runner
            }
        }
    }

    @Test public void sealedReopenDoesNotIncrementActiveRebuilds() throws Exception {
        var freshStore = new MemoryMetaStore();
        var freshRoot = temporary.newFolder("sealed-rebuild").toPath();
        var database = new ReliveClientConfig.Database("dynamodb", "unused", "ns", URI.create("http://127.0.0.1:1"),
                "us-east-1", null, null, null, 2000, 2);
        var smallConfig = new ReliveClientConfig(freshRoot, "demo", List.of("a"), database, 12, 500,
                SegmentFormat.MAX_PAYLOAD_BYTES, 1 << 20, ReliveClientConfig.DEFAULT_SEGMENT_ROWS, 30_000,
                64 << 20, 256 * 1024, null, ReliveClientConfig.Maintenance.DEFAULTS);
        var freshDir = freshRoot.resolve(ReliveClient.initialize(smallConfig, freshStore).storageId().toString());
        try (var w = new SealedFixtureWriter(freshDir, freshStore, new MetaStore.Shard("demo", "a"), 1 << 20)) {
            w.write(List.of(new Protocol.Mutation("01", 1, "aa".repeat(500))));
        }
        // Tiny 2 KiB cache so the sealed segment evicts immediately on unpin, forcing a reopen on the second read!
        var tinyCache = new ReadCache(2048);
        long rebuildsBefore = ProcessMetrics.rebuilds.sum();
        long activeBefore = ProcessMetrics.activeRebuilds.sum();
        try (var reader = ReliveClient.openExisting(smallConfig, freshStore, null, true, tinyCache, false)) {
            // Directly pin & evict sealed view via Branch A/B (first force it into ReadCache via a range scan, then reopen).
            var scans = List.of(new Protocol.Scan("00", true, "ff", true, false, 10));
            reader.stream("a", new Protocol.Read(2, scans), new ReliveClient.ReadSink() {
                @Override public void begin(long ts, int count) {}
                @Override public void entry(int scan, Protocol.Entry entry) {}
            });
            reader.stream("a", new Protocol.Read(2, scans), new ReliveClient.ReadSink() {
                @Override public void begin(long ts, int count) {}
                @Override public void entry(int scan, Protocol.Entry entry) {}
            });
        }
        assertTrue("rebuilds must increment on sealed reopen", ProcessMetrics.rebuilds.sum() > rebuildsBefore);
        assertEquals("sealed reopen must NEVER increment active_rebuilds", activeBefore, ProcessMetrics.activeRebuilds.sum());
    }

    @Test public void flushPurgesRetiredSealedSegmentsAfterHeldSnapshotsDrainAndRotateDoesNot() throws Exception {
        var freshStore = new MemoryMetaStore();
        var freshObjects = new MemoryObjectStore();
        var freshRoot = temporary.newFolder("purge-sealed").toPath();
        var database = new ReliveClientConfig.Database("dynamodb", "unused", "ns", URI.create("http://127.0.0.1:1"),
                "us-east-1", null, null, null, 2000, 2);
        var cache = new ReadCache(64L << 20);
        var flushNow = new ReliveClientConfig.Maintenance(1, 1L << 40, 1L << 40, 1L << 30, 4, 1L << 20,
                100, 1L << 40, 1L << 30, 1 << 16, 1_000_000, 60_000, 60_000, 0);
        var cfg = new ReliveClientConfig(freshRoot, "demo", List.of("a"), database, 12, 500,
                SegmentFormat.MAX_PAYLOAD_BYTES, 1 << 20, ReliveClientConfig.DEFAULT_SEGMENT_ROWS, 30_000,
                64L << 20, 256 * 1024, null, flushNow);
        var storageId = ReliveClient.initialize(cfg, freshStore).storageId();
        var freshDir = freshRoot.resolve(storageId.toString());
        var shard = new MetaStore.Shard("demo", "a");

        // Seed 2 sealed segments and warm them into ReadCache.
        try (var w = new SealedFixtureWriter(freshDir, freshStore, shard, 1 << 20)) {
            w.write(List.of(new Protocol.Mutation("01", 1, "aa".repeat(500))));
        }
        try (var w = new SealedFixtureWriter(freshDir, freshStore, shard, 1 << 20)) {
            w.write(List.of(new Protocol.Mutation("02", 2, "bb".repeat(500))));
        }
        long purgedBefore = ProcessMetrics.retiredSegmentsPurged.sum();
        long sealedEvictBefore = ProcessMetrics.sealedEvictions.sum();

        try (var reader = ReliveClient.openExisting(cfg, freshStore, freshObjects, true, cache, false)) {
            assertEquals("aa".repeat(500), reader.readVersion("a", "01", 10).value());
            assertEquals("bb".repeat(500), reader.readVersion("a", "02", 10).value());
            assertTrue("sealed segments must be cached before flush", cache.liveSealedBytes() > 0);

            // Hold an older layout snapshot via shared LayoutCache.Entry while Flush lands.
            var layoutReader = new LayoutReader(freshStore, shard, 12, IoExecutor.POOL, new ClientMetrics(),
                    new LayoutCache.Scope(freshStore.location(), "demo", storageId, "a"), cache);
            try {
                var heldSnap = layoutReader.cachedAndHoldSnapshot();
                try {
                    var flushReport = Maintenance.runOnce(cfg,
                            new Maintenance.Options(List.of(), temporary.newFolder("purge-tmp").toPath(), true, false, false),
                            freshStore, freshObjects).get(0);
                    assertNull(flushReport.toString(), flushReport.failure());
                    assertEquals("flush must actually run and remove both sealed segments", 0, flushReport.segments().sealed());
                    layoutReader.fresh();
                    // While older snapshot is still held, retired sealed segments must NOT be purged yet!
                    assertEquals(purgedBefore, ProcessMetrics.retiredSegmentsPurged.sum());
                    assertTrue(cache.liveSealedBytes() > 0);
                } finally {
                    layoutReader.entry().unhold(heldSnap);
                }
                // Once older snapshot drains, retired sealed segments must be purged immediately!
                assertEquals("both flushed sealed segments must be purged",
                        purgedBefore + 2, ProcessMetrics.retiredSegmentsPurged.sum());
                assertEquals(0L, cache.liveSealedBytes());
                assertEquals(0L, ((Number) cache.snapshot().get("sealed_segment_bytes")).longValue());
                assertEquals("purge must never count as eviction", sealedEvictBefore, ProcessMetrics.sealedEvictions.sum());
                assertFalse("purge must never trip eviction cooldown", cache.hasRecentBlockEviction(System.nanoTime()));
            } finally {
                layoutReader.close();
            }
            // Verify reads still succeed via the new L0 SST.
            assertEquals("aa".repeat(500), reader.readVersion("a", "01", 10).value());
            assertEquals("bb".repeat(500), reader.readVersion("a", "02", 10).value());
        }
    }
}
