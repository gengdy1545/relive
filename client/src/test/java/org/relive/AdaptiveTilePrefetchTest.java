package org.relive;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import software.amazon.awssdk.core.ResponseInputStream;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static org.junit.Assert.*;

/**
 * Deterministic unit, concurrency, and adversarial tests for:
 *  - Adaptive 4-gate aligned-tile L1 point read-ahead (SortedRun + ReadCache)
 *  - Retired-run purge on LayoutCache transitions (LayoutCache + ReadCache)
 *  - Shared ref-counted S3ObjectStore pool & zero-alloc forReader() (S3ObjectStore)
 */
public class AdaptiveTilePrefetchTest {
    @Rule public TemporaryFolder temp = new TemporaryFolder();

    private static String hexKey(int i) {
        return String.format("%08x", i);
    }

    private static String hexVal(int i) {
        return String.format("%08x", i).repeat(32); // 256 hex chars (128 bytes) -> ~125 rows/16KiB block
    }

    private record BuiltSst(byte[] data, int rows, SortedRun.Written meta) {}

    /** Builds a real checksummed SST with enough rows to span at least {@code targetBlocks} blocks. */
    private BuiltSst buildSst(int rows) throws IOException {
        var file = temp.newFolder().toPath().resolve("sst-" + UUID.randomUUID());
        int[] idx = {0};
        var written = SortedRun.writeFile(file, () -> {
            if (idx[0] >= rows) return null;
            int i = idx[0]++;
            return new SortedRun.Row(hexKey(i), 1L, hexVal(i));
        }, rows);
        return new BuiltSst(Files.readAllBytes(file), rows, written);
    }

    private static final class CountingInput implements SortedRun.Input {
        final byte[] data;
        final AtomicInteger calls = new AtomicInteger();
        final AtomicLong bytesRead = new AtomicLong();
        final AtomicLong maxEndOffset = new AtomicLong();
        volatile IOException injectFailure;
        volatile CountDownLatch blockReadsLatch;
        volatile CountDownLatch readEnteredLatch;
        volatile int failAfterCalls = -1;

        CountingInput(byte[] data) { this.data = data; }

        @Override public long size() { return data.length; }
        @Override public void close() {}

        @Override public ByteBuffer read(int length, long offset) throws IOException {
            int n = calls.incrementAndGet();
            var entered = readEnteredLatch;
            if (entered != null) entered.countDown();
            var latch = blockReadsLatch;
            if (latch != null) {
                try { assertTrue(latch.await(10, TimeUnit.SECONDS)); }
                catch (InterruptedException e) { Thread.currentThread().interrupt(); throw new IOException(e); }
            }
            var fail = injectFailure;
            if (fail != null && (failAfterCalls < 0 || n > failAfterCalls)) throw fail;
            bytesRead.addAndGet(length);
            maxEndOffset.accumulateAndGet(offset + length, Math::max);
            return ByteBuffer.wrap(Arrays.copyOfRange(data, (int) offset, (int) offset + length));
        }
    }

    private static SortedRun.Row pointRead(SortedRun run, int keyIdx, SortedRun.Opening opening) throws IOException {
        String key = hexKey(keyIdx);
        return run.visible(new Protocol.Scan(key, true, key, true, false, 1), 10L, opening).next();
    }

    @Test public void hybenchStormAlignedTilesCutReadsAndPreserveExactness() throws Exception {
        // ~556 blocks (> DEFAULT_MIN_PREFETCH_BLOCKS = 512), ~10 MB SST
        var sst = buildSst(60_000);
        // 1. Baseline (adaptiveTilePrefetch = false)
        var baseIn = new CountingInput(sst.data());
        var baseCache = new ReadCache(64L << 20);
        int baseDataCalls;
        try (var run = new SortedRun(baseIn, baseCache, UUID.randomUUID(), 256 * 1024, null, 0, false, false)) {
            assertTrue("Expected >= 512 blocks, got " + run.blockCount(), run.blockCount() >= 512);
            assertNull(run.heat());
            int openCalls = baseIn.calls.get();
            // Hit ~450 blocks across zones 0..1 in shuffled order (modeling a hot HyBench SST storm).
            var order = new ArrayList<Integer>();
            for (int i = 0; i < 48_000; i += 20) order.add(i);
            Collections.shuffle(order, new Random(42));
            for (int k : order) {
                var r = pointRead(run, k, null);
                assertNotNull(r);
                assertEquals(hexVal(k), r.value());
            }
            baseDataCalls = baseIn.calls.get() - openCalls;
        }

        // 2. Adaptive aligned-tile prefetch (adaptiveTilePrefetch = true, default opening = null!)
        var optIn = new CountingInput(sst.data());
        var optCache = new ReadCache(64L << 20);
        long tilesBefore = ProcessMetrics.prefetchTiles.sum();
        long blocksBefore = ProcessMetrics.prefetchBlocks.sum();
        long hitsBefore = ProcessMetrics.prefetchHits.sum();
        long wastedBefore = ProcessMetrics.prefetchWastedEvictions.sum();

        int optDataCalls;
        try (var run = new SortedRun(optIn, optCache, UUID.randomUUID(), 256 * 1024, null, 0, false, true)) {
            assertNotNull(run.heat());
            // Verify forReader() shares the exact same RunHeat instance across clients.
            var view = run.forReader(new ObjectStore() {
                @Override public void put(String name, java.nio.file.Path file) {}
                @Override public SortedRun.Input open(String name, long bytes) { return optIn; }
                @Override public void delete(String name) {}
                @Override public void close() {}
            });
            assertSame(run.heat(), view.heat());

            int openCalls = optIn.calls.get();
            var order = new ArrayList<Integer>();
            for (int i = 0; i < 48_000; i += 20) order.add(i);
            Collections.shuffle(order, new Random(42));

            // Execute concurrently with 8 threads to verify deadlock-free single-flight + exactness.
            var pool = Executors.newFixedThreadPool(8);
            try {
                var tasks = new ArrayList<Callable<Void>>();
                for (int t = 0; t < 8; t++) {
                    int tid = t;
                    tasks.add(() -> {
                        for (int idx = tid; idx < order.size(); idx += 8) {
                            int k = order.get(idx);
                            var r = pointRead(run, k, null);
                            assertNotNull("Missing key " + k, r);
                            assertEquals(hexVal(k), r.value());
                        }
                        return null;
                    });
                }
                for (var f : pool.invokeAll(tasks)) f.get();
            } finally {
                pool.shutdownNow();
            }
            optDataCalls = optIn.calls.get() - openCalls;

            // Touch every key in the SST once so every speculative block (including the final tile's tail) is promoted.
            for (int k = 0; k < 60_000; k += 10) {
                var r = pointRead(run, k, null);
                assertNotNull(r);
                assertEquals(hexVal(k), r.value());
            }
            assertEquals("All speculative blocks must be promoted", 0L, optCache.speculativeBlockBytes());
            assertEquals("No leaked in-flight speculative bytes", 0L, optCache.inFlightSpeculativeBytes());
            assertTrue("Expected >= 75% fewer data GETs: opt=" + optDataCalls + " vs base=" + baseDataCalls,
                    optDataCalls * 4 <= baseDataCalls);
            assertTrue("Expected prefetch tiles > 0", ProcessMetrics.prefetchTiles.sum() > tilesBefore);
            assertTrue("Expected prefetch blocks > 0", ProcessMetrics.prefetchBlocks.sum() > blocksBefore);
            assertTrue("Expected prefetch hits > 0", ProcessMetrics.prefetchHits.sum() > hitsBefore);
            assertEquals("Expected zero wasted evictions", wastedBefore, ProcessMetrics.prefetchWastedEvictions.sum());
            assertTrue("Expected Tier 2 escalation (specHits >= 32)", run.heat().speculativeHits() >= 32);
        }
    }

    @Test public void corruptSpeculativeNeighborDoesNotFailDemandedPointRead() throws Exception {
        var sst = buildSst(60_000);
        var cache = new ReadCache(64L << 20);
        byte[] corrupted = sst.data().clone();
        // Walk block offsets from footer directory cleanly via a small helper read:
        ByteBuffer footer = ByteBuffer.wrap(sst.data(), sst.data().length - 24, 24);
        long dirOff = footer.getLong();
        int dirLen = footer.getInt();
        ByteBuffer dir = ByteBuffer.wrap(sst.data(), (int) dirOff, dirLen);
        int blocks = dir.getInt();
        long[] offs = new long[blocks];
        int[] lens = new int[blocks];
        String[] fkeys = new String[blocks];
        for (int b = 0; b < blocks; b++) {
            offs[b] = dir.getLong();
            lens[b] = dir.getInt();
            dir.getInt(); // rows
            int klen = dir.getInt();
            fkeys[b] = new String(sst.data(), dir.position(), klen);
            dir.position(dir.position() + klen + 8); // skip key + ts
        }

        // Corrupt block 161 (CRC mismatch) while leaving block 160 (in same aligned tile [160..168)) valid!
        int corruptBlockOffset = (int) offs[161] + 10;
        corrupted[corruptBlockOffset] ^= 0x55;

        var badIn = new CountingInput(corrupted);
        try (var run = new SortedRun(badIn, cache, UUID.randomUUID(), 256 * 1024, null, 0, false, true)) {
            assertNotNull("Expected >= 512 blocks so RunHeat is active", run.heat());
            // Warm up Gate 2 + Gate 3 inside zone 0 (blocks 0..120, well away from block 161).
            for (int b = 0; b < 60; b += 2) {
                var row = run.visible(new Protocol.Scan(fkeys[b], true, fkeys[b], true, false, 1), 10L, null).next();
                assertNotNull(row);
                assertEquals(fkeys[b], row.key());
            }
            // Demand block 160 while a coalesced waiter concurrently demands corrupt neighbor 161:
            // k160 MUST succeed via aligned tile prefetch, and coalesced k161 MUST fail cleanly without hanging!
            long tilesBefore = ProcessMetrics.prefetchTiles.sum();
            int k160 = Integer.parseInt(fkeys[160], 16) + 1;
            int k161 = Integer.parseInt(fkeys[161], 16) + 1;
            var entered = new CountDownLatch(1);
            var release = new CountDownLatch(1);
            badIn.readEnteredLatch = entered;
            badIn.blockReadsLatch = release;
            var pool = Executors.newFixedThreadPool(2);
            try {
                var f160 = pool.submit(() -> pointRead(run, k160, null));
                assertTrue(entered.await(5, TimeUnit.SECONDS));
                var f161 = pool.submit(() -> {
                    try {
                        pointRead(run, k161, null);
                        return false;
                    } catch (IOException expected) {
                        return true;
                    }
                });
                Thread.sleep(50);
                badIn.blockReadsLatch = null;
                badIn.readEnteredLatch = null;
                release.countDown();
                var ok = f160.get(5, TimeUnit.SECONDS);
                assertNotNull(ok);
                assertEquals(hexVal(k160), ok.value());
                assertTrue("Coalesced waiter on corrupt neighbor must fail cleanly", f161.get(5, TimeUnit.SECONDS));
            } finally {
                pool.shutdownNow();
            }
            assertTrue("Expected aligned tile prefetch to fire on block 160",
                    ProcessMetrics.prefetchTiles.sum() > tilesBefore);

            // Subsequent direct demand of corrupt block 161 MUST still fail CRC verification!
            assertThrows(IOException.class, () -> pointRead(run, k161, null));
        }
    }

    @Test public void injectedIoErrorMidTileReleasesAllClaimedNeighbors() throws Exception {
        var sst = buildSst(60_000);
        var in = new CountingInput(sst.data());
        var cache = new ReadCache(64L << 20);
        try (var run = new SortedRun(in, cache, UUID.randomUUID(), 256 * 1024, null, 0, false, true)) {
            // Warm up to Tier 1 on blocks 0..60
            for (int k = 0; k < 4_000; k += 80) {
                assertNotNull(pointRead(run, k, null));
            }
            // Inject transient IOException on the very next S3 read while 6 threads race in tile [160..176).
            in.failAfterCalls = in.calls.get();
            in.injectFailure = new IOException("Simulated S3 timeout");
            var pool = Executors.newFixedThreadPool(6);
            try {
                var futs = new ArrayList<java.util.concurrent.Future<Boolean>>();
                for (int t = 0; t < 6; t++) {
                    int key = 12_000 + t * 70;
                    futs.add(pool.submit(() -> {
                        try {
                            pointRead(run, key, null);
                            return false;
                        } catch (IOException expected) {
                            return true;
                        }
                    }));
                }
                for (var f : futs) assertTrue("Expected IOException without hang", f.get(5, TimeUnit.SECONDS));
            } finally {
                pool.shutdownNow();
            }
            // Clear fault: every key in that tile MUST now succeed cleanly (zero leaked loadingBlocks claims!).
            in.injectFailure = null;
            for (int t = 0; t < 6; t++) {
                int key = 12_000 + t * 70;
                var row = pointRead(run, key, null);
                assertNotNull(row);
                assertEquals(hexVal(key), row.value());
            }
        }
    }

    @Test public void coalescedWaitersCreditSpecHitsAndClearSpeculativeBytes() throws Exception {
        var sst = buildSst(60_000);
        var in = new CountingInput(sst.data());
        var cache = new ReadCache(64L << 20);
        try (var run = new SortedRun(in, cache, UUID.randomUUID(), 256 * 1024, null, 0, false, true)) {
            assertNotNull(run.heat());
            // Warm up zone 0 so Tier 1 (K=8) is active (spread across blocks 0..60).
            for (int k = 0; k < 6_000; k += 120) {
                assertNotNull(pointRead(run, k, null));
            }
            long specHitsBefore = run.heat().speculativeHits();
            int callsBefore = in.calls.get();
            // Pause the next tile read so another thread coalesces on a speculative sibling block in-flight.
            var entered = new CountDownLatch(1);
            var release = new CountDownLatch(1);
            in.readEnteredLatch = entered;
            in.blockReadsLatch = release;

            var pool = Executors.newFixedThreadPool(2);
            try {
                // Blocks 112 and 114 (keys ~12_150 and ~12_380) are strictly inside the SAME aligned tile [112..120).
                var t1 = pool.submit(() -> pointRead(run, 12_150, null));
                assertTrue(entered.await(5, TimeUnit.SECONDS));
                var t2 = pool.submit(() -> pointRead(run, 12_380, null));
                Thread.sleep(50);
                in.blockReadsLatch = null;
                in.readEnteredLatch = null;
                release.countDown();
                assertEquals(hexVal(12_150), t1.get(5, TimeUnit.SECONDS).value());
                assertEquals(hexVal(12_380), t2.get(5, TimeUnit.SECONDS).value());
            } finally {
                pool.shutdownNow();
            }
            assertEquals("Coalesced pair must issue exactly 1 S3 GET", callsBefore + 1, in.calls.get());
            assertTrue("Coalesced waiter must credit speculative hit", run.heat().speculativeHits() > specHitsBefore);
            assertEquals(0L, cache.inFlightSpeculativeBytes());
        }
    }

    @Test public void openingTailBlockSkipsTileExpansion() throws Exception {
        var sst = buildSst(60_000);
        var in = new CountingInput(sst.data());
        var cache = new ReadCache(64L << 20);
        var opening = new SortedRun.Opening();
        // Give a hint covering directory + last 32 KiB of data blocks so the final block lives inside openingTail.
        int hint = sst.meta().tailBytes() + 32 * 1024;
        try (var run = new SortedRun(in, cache, UUID.randomUUID(), 256 * 1024, opening, hint, false, true)) {
            assertNotNull(run.heat());
            // Warm up to Tier 1 on blocks 0..60 (using null opening so openingTail isn't used for early blocks).
            for (int k = 0; k < 6_000; k += 120) assertNotNull(pointRead(run, k, null));
            int callsBefore = in.calls.get();
            // Now read the very last key (inside openingTail) with opening -> MUST do 0 extra S3 calls!
            var last = pointRead(run, 59_999, opening);
            assertNotNull(last);
            assertEquals(hexVal(59_999), last.value());
            assertEquals("Demanded block inside openingTail must not expand left into an S3 GET",
                    callsBefore, in.calls.get());
        }
    }

    @Test public void smallSstColdZoneSparseRateAndDecayStayAtSingleBlock() throws Exception {
        // 1. Small remainder SST (< 512 blocks) -> heat == null, 0 speculative blocks even under intense misses.
        var small = buildSst(6_000); // ~95 blocks < 512
        var smallIn = new CountingInput(small.data());
        var cache = new ReadCache(64L << 20);
        try (var run = new SortedRun(smallIn, cache, UUID.randomUUID(), 256 * 1024, null, 0, false, true)) {
            assertTrue(run.blockCount() < SortedRun.DEFAULT_MIN_PREFETCH_BLOCKS);
            assertNull("Small SST must not enable RunHeat", run.heat());
            for (int k = 0; k < 5_000; k += 100) assertNotNull(pointRead(run, k, null));
            assertEquals(0L, cache.speculativeBlockBytes());
        }

        // 2. Sparse rate (< 50 misses/s, like sysbench-10e / sysbench-1e per-SST) + Gate 3 cold zone + burst decay:
        var heat = new SortedRun.RunHeat(4_400);
        long t = 1_000_000_000L;
        // 30 misses at 20 misses/s (50 ms apart) -> below 50 misses/s AND below 1.25%/s -> ALWAYS K=1!
        for (int i = 0; i < 30; i++) {
            t += TimeUnit.MILLISECONDS.toNanos(50);
            assertEquals(1, heat.chooseTileSize(i, t));
        }
        // Now burst at 200 misses/s (5 ms apart = 4.5%/s) in zone 0 -> activates Tier 1 (K=8).
        int activated = 1;
        for (int i = 0; i < 30; i++) {
            t += TimeUnit.MILLISECONDS.toNanos(5);
            activated = Math.max(activated, heat.chooseTileSize(i, t));
        }
        assertEquals(SortedRun.RunHeat.TIER1_TILE, activated);
        // Stray first miss in cold zone 10 (block 2560, zoneMisses==1) MUST stay K=1 (Gate 3)!
        t += TimeUnit.MILLISECONDS.toNanos(5);
        assertEquals(1, heat.chooseTileSize(2560, t));
        // Burst-end decay: 2 seconds later, even a miss in warm zone 0 MUST snap back to K=1!
        t += TimeUnit.SECONDS.toNanos(2);
        assertEquals(1, heat.chooseTileSize(10, t));
    }

    @Test public void gate4CircuitBreakerTripsAndResetsAfterCooldown() {
        var heat = new SortedRun.RunHeat(1_000);
        long t = 10_000_000_000L;
        // Ramp into Tier 1 in zone 0 (200 misses/s)
        for (int i = 0; i < 26; i++) {
            t += TimeUnit.MILLISECONDS.toNanos(5);
            heat.chooseTileSize(i % 10, t);
        }
        assertEquals(SortedRun.RunHeat.TIER1_TILE, heat.chooseTileSize(5, t + 5_000_000L));
        // Simulate 256 speculative blocks loaded with only 10 hits (3.9% < 20% utility) over > 5 seconds.
        t += TimeUnit.MILLISECONDS.toNanos(5);
        heat.onSpeculativeLoaded(256, t);
        for (int i = 0; i < 10; i++) heat.onSpeculativeHit(t + i * 1_000_000L);
        long tripsBefore = ProcessMetrics.prefetchBreakerTrips.sum();
        t += TimeUnit.SECONDS.toNanos(6);
        // Feed fresh fast misses right after 6s -> breaker MUST trip to K=1!
        assertEquals(1, heat.chooseTileSize(5, t));
        assertTrue(heat.inCooldown(t));
        assertEquals(tripsBefore + 1, ProcessMetrics.prefetchBreakerTrips.sum());
        // Still locked during 60s cooldown even under fast misses:
        for (int i = 0; i < 25; i++) {
            t += TimeUnit.MILLISECONDS.toNanos(5);
            assertEquals(1, heat.chooseTileSize(5, t));
        }
        // After 60s cooldown expires, window resets cleanly and fast burst can re-enable Tier 1.
        t += TimeUnit.SECONDS.toNanos(61);
        int afterCooldown = 1;
        for (int i = 0; i < 28; i++) {
            t += TimeUnit.MILLISECONDS.toNanos(5);
            afterCooldown = Math.max(afterCooldown, heat.chooseTileSize(5, t));
        }
        assertEquals(SortedRun.RunHeat.TIER1_TILE, afterCooldown);
    }

    @Test public void retiredRunPurgeFreesDeadBlocksWithoutTrippingEvictionCooldown() throws Exception {
        var root = temp.newFolder().toPath();
        var db = new ReliveClientConfig.Database("dynamodb", "unused", "ns", null, "us-east-2",
                null, null, null, 2000, 0);
        // Tight 4 MiB cache: 4 consecutive L1 lowers (~1.5 MiB each) would overflow without purge!
        var config = new ReliveClientConfig(root, "purge-demo", List.of("a"), db, 12, 5000,
                SegmentFormat.MAX_PAYLOAD_BYTES, 1 << 20, 10000, 10000, 16L << 20, 64 * 1024,
                null, ReliveClientConfig.Maintenance.DEFAULTS, ReliveClientConfig.Reads.DEFAULTS,
                ReliveClientConfig.GroupCommit.DEFAULTS);
        var meta = new MemoryMetaStore();
        var catalog = ReliveClient.initialize(config, meta);
        var shard = new MetaStore.Shard("purge-demo", "a");
        var objects = new MemoryObjectStore();
        var cache = new ReadCache(4L << 20);

        long runsPurgedBefore = ProcessMetrics.retiredRunsPurged.sum();
        long blocksPurgedBefore = ProcessMetrics.retiredBlocksPurged.sum();

        try (var reader = ReliveClient.openExisting(config, meta, objects, true, cache, true, true)) {
            Layout.Run prevRun = null;
            for (int gen = 0; gen < 4; gen++) {
                // Create a ~1.2 MiB L1 SST (60 blocks) and publish a Lower replacing prevRun.
                var sst = buildSst(4_500);
                var runId = UUID.randomUUID();
                var tmpPath = temp.newFile("l1-" + gen + ".sst").toPath();
                Files.write(tmpPath, sst.data());
                objects.put(ReliveClient.objectName(catalog.storageId(), runId), tmpPath);
                int tailHint = SortedRun.usableTail(sst.meta().tailBytes(), sst.meta().bytes()) ? sst.meta().tailBytes() : 0;
                var nextRun = new Layout.Run(runId, 1, sst.meta().bytes(), sst.rows(),
                        sst.meta().bounds().lower(), sst.meta().bounds().upper(),
                        sst.meta().minTs(), sst.meta().maxTs(), tailHint);
                var retired = prevRun == null ? List.<UUID>of() : List.of(prevRun.id());
                meta.land(shard, new LayoutEvent.Lower(UUID.randomUUID(), UUID.randomUUID(),
                        List.of(), retired, List.of(nextRun), 1));
                // Force layout refresh by installing via freshSnapshot on a direct LayoutReader or waiting/reading:
                // Force a fresh layout check using reader's shared LayoutCache entry:
                var entry = LayoutCache.acquire(new LayoutCache.Scope(meta.location(), "purge-demo", catalog.storageId(), "a"),
                        shard, "test-driver", meta, IoExecutor.POOL, cache);
                try {
                    entry.fresh(System.nanoTime());
                } finally {
                    entry.release("test-driver");
                }
                // Read ~30 blocks from the newly installed L1 SST.
                for (int k = 0; k < 4_500; k += 150) {
                    var res = reader.readVersion("a", hexKey(k), 10L);
                    assertNotNull(res);
                    assertEquals(hexVal(k), res.value());
                }
                prevRun = nextRun;
            }
            assertTrue("Expected retired L1 runs purged", ProcessMetrics.retiredRunsPurged.sum() > runsPurgedBefore);
            assertTrue("Expected retired L1 blocks purged", ProcessMetrics.retiredBlocksPurged.sum() > blocksPurgedBefore);
            assertFalse("Purge MUST NOT trip eviction cooldown gate", cache.hasRecentBlockEviction(System.nanoTime()));
            assertEquals("No leaked speculative bytes after purge", 0L, cache.speculativeBlockBytes());
        }
    }

    @Test public void sharedS3ObjectStorePoolRefCountingAndForReaderZeroAlloc() throws Exception {
        var created = new AtomicInteger();
        var closedCount = new AtomicInteger();
        var data = new byte[65_536];
        new Random(7).nextBytes(data);

        java.util.function.Supplier<S3Client> mockFactory = () -> {
            created.incrementAndGet();
            var stopped = new AtomicBoolean();
            return new S3Client() {
                @Override public String serviceName() { return "s3"; }
                @Override public void close() {
                    assertTrue("S3Client must only close once", stopped.compareAndSet(false, true));
                    closedCount.incrementAndGet();
                }
                @Override public ResponseInputStream<GetObjectResponse> getObject(Consumer<GetObjectRequest.Builder> cfg) {
                    if (stopped.get()) throw new IllegalStateException("closed");
                    var b = GetObjectRequest.builder();
                    cfg.accept(b);
                    var req = b.build();
                    var parts = req.range().substring("bytes=".length()).split("-");
                    int s = Integer.parseInt(parts[0]), e = Integer.parseInt(parts[1]);
                    var resp = GetObjectResponse.builder().eTag("etag-1")
                            .contentRange("bytes " + s + "-" + e + "/" + data.length).build();
                    return new ResponseInputStream<>(resp, new ByteArrayInputStream(data, s, e - s + 1));
                }
            };
        };

        var ep = URI.create("https://s3.us-east-2.example.invalid");
        String secret = "secret-" + UUID.randomUUID();
        var handles = new ArrayList<S3ObjectStore>();
        for (int i = 0; i < 8; i++) {
            handles.add(S3ObjectStore.connectPooled(ep, "us-east-2", false, "ak", secret, "tok", "bkt", "pfx", mockFactory));
        }
        assertEquals("8 clients with identical credentials must share 1 S3Client", 1, created.get());
        for (int i = 1; i < 8; i++) assertTrue(handles.get(0).sharesClientWith(handles.get(i)));

        // Different credentials must NOT alias the pool.
        try (var otherCred = S3ObjectStore.connectPooled(ep, "us-east-2", false, "ak2", secret, "tok", "bkt", "pfx", mockFactory)) {
            assertEquals(2, created.get());
            assertFalse(handles.get(0).sharesClientWith(otherCred));
        }
        assertEquals(1, closedCount.get());

        // forReader() between handles on the same shared pool returns exact same Input (zero wrapper alloc!).
        var input = handles.get(0).open("run.sst", data.length);
        input.read(1024, 0); // binds ETag
        assertSame("Same shared pool must return this (zero wrapper alloc)", input, input.forReader(handles.get(3)));

        // Closing 7 of 8 (including double-close on handle 0!) MUST keep shared S3Client alive.
        handles.get(0).close();
        handles.get(0).close(); // idempotent double-close!
        for (int i = 1; i < 7; i++) handles.get(i).close();
        assertEquals("Shared S3Client must stay open while 1 handle remains", 1, closedCount.get());
        // Still readable through handle 7!
        assertEquals(1024, input.forReader(handles.get(7)).read(1024, 1024).remaining());

        // Closing final 8th handle releases and closes S3Client.
        handles.get(7).close();
        assertEquals("Final close must release shared S3Client", 2, closedCount.get());

        // Re-opening after full close creates a fresh S3Client and forReader() switches cleanly onto it.
        try (var fresh = S3ObjectStore.connectPooled(ep, "us-east-2", false, "ak", secret, "tok", "bkt", "pfx", mockFactory)) {
            assertEquals(3, created.get());
            var borrowed = input.forReader(fresh);
            assertNotSame("New SharedClient must create borrowed input", input, borrowed);
            assertEquals(1024, borrowed.read(1024, 2048).remaining());
        }
        assertEquals(3, closedCount.get());
    }

    @Test public void gate1HeadroomEvictionCooldownSpecCapAndLiveResourceBurst() throws Exception {
        long mib = 1L << 20;
        var cache = new ReadCache(4 * mib); // reserve = 1 MiB
        long now = System.nanoTime();

        // 1. Live resource burst (pinned, no trim() yet) immediately shrinks Gate 1 headroom.
        ReadCache.Resource heavy = new ReadCache.Resource() {
            @Override public long weight() { return 3 * mib; } // free = 1 MiB <= reserve (1 MiB)
            @Override public ReadCache.Kind kind() { return ReadCache.Kind.SST; }
            @Override public void close() {}
        };
        var pin = cache.pin("sst-heavy", ReadCache.Resource.class, () -> heavy);
        assertEquals(3 * mib, cache.liveResourceBytes());
        assertFalse("free == reserve must immediately block speculative reservation",
                cache.tryReserveSpeculative(16 * 1024, now));
        pin.close();

        // Purge idle resource cleanly and confirm liveResourceBytes drops back to 0 immediately.
        cache.purgeRuns(List.of("sst-heavy"));
        assertEquals(0L, cache.liveResourceBytes());

        // 2. Speculative cap = (free - reserve) / 2 = (4 - 1)/2 = 1.5 MiB.
        assertTrue(cache.tryReserveSpeculative(1024 * 1024, now)); // 1.0 MiB reserved
        assertEquals(1024 * 1024, cache.inFlightSpeculativeBytes());
        assertFalse("Exceeding specCap must reject", cache.tryReserveSpeculative(600 * 1024, now));
        cache.releaseSpeculative(1024 * 1024);
        assertEquals(0L, cache.inFlightSpeculativeBytes());

        // 3. Real block eviction trips 30s Gate 1 cooldown, then clears once cooldown expires.
        ReadCache.Sized bigBlock = () -> mib;
        for (int i = 0; i < 6; i++) cache.putBlock("blk-" + i, bigBlock); // 6 MiB > 4 MiB -> evicts!
        long afterEvict = System.nanoTime();
        assertTrue(cache.hasRecentBlockEviction(afterEvict));
        assertFalse("Eviction cooldown must reject speculative reservation",
                cache.tryReserveSpeculative(16 * 1024, afterEvict));
        // Free up blocks via purge won't clear cooldown, but advancing past EVICTION_COOLDOWN_NANOS does.
        var cache2 = new ReadCache(4 * mib);
        ReadCache.Sized small = () -> 512 * 1024;
        for (int i = 0; i < 10; i++) cache2.putBlock("k-" + i, small); // forces eviction, leaves 4 MiB full
        // Replace with tiny blocks so free > reserve while eviction cooldown is still active
        for (int i = 0; i < 10; i++) cache2.putBlock("k-" + i, () -> 1024);
        long tEvict = System.nanoTime();
        assertFalse(cache2.tryReserveSpeculative(16 * 1024, tEvict));
        assertTrue("After 30s cooldown expires, Gate 1 re-opens cleanly",
                cache2.tryReserveSpeculative(16 * 1024, tEvict + ReadCache.EVICTION_COOLDOWN_NANOS + 1));
        cache2.releaseSpeculative(16 * 1024);
    }

    @Test public void gate2ColdRatioBlocksWarmSstFromPrefetching() {
        var heat = new SortedRun.RunHeat(1_000);
        long t = 10_000_000_000L;
        // Flood 500 hits in the current epoch so coldRatio << 0.70 even under 200 misses/s.
        for (int i = 0; i < 500; i++) heat.recordHit(t);
        for (int i = 0; i < 30; i++) {
            t += TimeUnit.MILLISECONDS.toNanos(5);
            assertEquals("Warm SST (coldRatio < 0.70) must stay K=1", 1, heat.chooseTileSize(i % 16, t));
        }
        // Advance 2 seconds so old hit epochs expire, then feed 26 fast cold misses -> coldRatio = 1.0 -> Tier 1!
        t += TimeUnit.SECONDS.toNanos(2);
        int activated = 1;
        for (int i = 0; i < 28; i++) {
            t += TimeUnit.MILLISECONDS.toNanos(5);
            activated = Math.max(activated, heat.chooseTileSize(i % 16, t));
        }
        assertEquals(SortedRun.RunHeat.TIER1_TILE, activated);
    }

    @Test public void rangeScanOnAdaptiveRunProducesZeroSpeculativeBlocks() throws Exception {
        var sst = buildSst(60_000);
        var in = new CountingInput(sst.data());
        var cache = new ReadCache(64L << 20);
        long tilesBefore = ProcessMetrics.prefetchTiles.sum();
        try (var run = new SortedRun(in, cache, UUID.randomUUID(), 256 * 1024, null, 0, false, true)) {
            assertNotNull(run.heat());
            // Range scan (point == false) over [0, 24_999] inclusive (25,000 rows) must never mark speculative blocks.
            var rows = run.visible(new Protocol.Scan(hexKey(0), true, hexKey(24_999), true, false, 25_000), 10L, null);
            int seen = 0;
            while (rows.next() != null) seen++;
            assertEquals(25_000, seen);
            assertEquals("Range scan must not mark speculative blocks", 0L, cache.speculativeBlockBytes());
            assertEquals("Range scan must not increment prefetchTiles", tilesBefore, ProcessMetrics.prefetchTiles.sum());
        }
    }

    @Test public void openingTailClampsRightTileExpansion() throws Exception {
        var sst = buildSst(60_000);
        // Inspect block offsets to place openingTail boundary strictly mid-tile near the end of the file.
        ByteBuffer footer = ByteBuffer.wrap(sst.data(), sst.data().length - 24, 24);
        long dirOff = footer.getLong();
        int dirLen = footer.getInt();
        ByteBuffer dir = ByteBuffer.wrap(sst.data(), (int) dirOff, dirLen);
        int blocks = dir.getInt();
        long[] offs = new long[blocks];
        String[] fkeys = new String[blocks];
        for (int b = 0; b < blocks; b++) {
            offs[b] = dir.getLong();
            dir.getInt(); // len
            dir.getInt(); // rows
            int klen = dir.getInt();
            fkeys[b] = new String(sst.data(), dir.position(), klen);
            dir.position(dir.position() + klen + 8);
        }
        // Choose tail boundary at a block whose index mod 8 == 5 (mid-tile!).
        int tailFirstBlock = blocks - 1;
        while (tailFirstBlock > 16 && (tailFirstBlock & 7) != 5) tailFirstBlock--;
        int targetBlock = tailFirstBlock - 1; // offset 4 in same aligned 8-block tile, right before openingTail!
        long tailStart = offs[tailFirstBlock];
        int tailHint = (int) (sst.data().length - tailStart);

        var in = new CountingInput(sst.data());
        var cache = new ReadCache(64L << 20);
        var opening = new SortedRun.Opening();
        try (var run = new SortedRun(in, cache, UUID.randomUUID(), 256 * 1024, opening, tailHint, false, true)) {
            assertNotNull(run.heat());
            // Warm up zone 0 (blocks 0..60) AND targetBlock's own zone (2 misses far from targetBlock's tile).
            for (int b = 0; b < 50; b += 2) {
                int k = Integer.parseInt(fkeys[b], 16) + 1;
                assertNotNull(pointRead(run, k, null));
            }
            int zoneStart = targetBlock & ~255;
            assertNotNull(pointRead(run, Integer.parseInt(fkeys[zoneStart], 16) + 1, null));
            assertNotNull(pointRead(run, Integer.parseInt(fkeys[zoneStart + 16], 16) + 1, null));

            in.maxEndOffset.set(0);
            int kTarget = Integer.parseInt(fkeys[targetBlock], 16) + 1;
            var res = pointRead(run, kTarget, opening);
            assertNotNull(res);
            assertEquals(hexVal(kTarget), res.value());
            assertTrue("Tile expansion must clamp strictly before openingTail (" + in.maxEndOffset.get() + " > " + tailStart + ")",
                    in.maxEndOffset.get() <= tailStart);

            // Reading tailFirstBlock with opening MUST hit openingTail with 0 extra S3 calls.
            int callsAfterTarget = in.calls.get();
            int kTail = Integer.parseInt(fkeys[tailFirstBlock], 16) + 1;
            var tailRes = pointRead(run, kTail, opening);
            assertNotNull(tailRes);
            assertEquals(hexVal(kTail), tailRes.value());
            assertEquals("Block inside openingTail must not trigger S3 read", callsAfterTarget, in.calls.get());
        }
    }

    @Test public void layoutCacheHeldSnapshotDefersPurgeUntilUnholdAndPurgesRetiredL0() throws Exception {
        var root = temp.newFolder().toPath();
        var db = new ReliveClientConfig.Database("dynamodb", "unused", "ns", null, "us-east-2",
                null, null, null, 2000, 0);
        var config = new ReliveClientConfig(root, "defer-purge", List.of("a"), db, 12, 5000,
                SegmentFormat.MAX_PAYLOAD_BYTES, 1 << 20, 10000, 10000, 16L << 20, 64 * 1024,
                null, ReliveClientConfig.Maintenance.DEFAULTS, ReliveClientConfig.Reads.DEFAULTS,
                ReliveClientConfig.GroupCommit.DEFAULTS);
        var meta = new MemoryMetaStore();
        var catalog = ReliveClient.initialize(config, meta);
        var shard = new MetaStore.Shard("defer-purge", "a");
        var objects = new MemoryObjectStore();
        var cache = new ReadCache(16L << 20);

        // Publish one L0 SST (keys 0..599) and one L1 SST (keys 0..1199) so reads open BOTH L0 and L1!
        var sst0 = buildSst(600);
        var l0Id = UUID.randomUUID();
        var l0Path = root.resolve(catalog.storageId().toString()).resolve(l0Id + ".sst");
        Files.createDirectories(l0Path.getParent());
        Files.write(l0Path, sst0.data());
        var l0Run = new Layout.Run(l0Id, 0, sst0.meta().bytes(), sst0.rows(),
                sst0.meta().bounds().lower(), sst0.meta().bounds().upper(),
                sst0.meta().minTs(), sst0.meta().maxTs());
        meta.land(shard, new LayoutEvent.Flush(UUID.randomUUID(), UUID.randomUUID(), List.of(), List.of(l0Run), 1L));

        var sst1 = buildSst(1_200);
        var l1Id = UUID.randomUUID();
        var l1Tmp = temp.newFile("l1-init.sst").toPath();
        Files.write(l1Tmp, sst1.data());
        objects.put(ReliveClient.objectName(catalog.storageId(), l1Id), l1Tmp);
        var l1Run = new Layout.Run(l1Id, 1, sst1.meta().bytes(), sst1.rows(),
                sst1.meta().bounds().lower(), sst1.meta().bounds().upper(),
                sst1.meta().minTs(), sst1.meta().maxTs(), 0);
        meta.land(shard, new LayoutEvent.Lower(UUID.randomUUID(), UUID.randomUUID(),
                List.of(), List.of(), List.of(l1Run), 1));

        try (var reader = ReliveClient.openExisting(config, meta, objects, true, cache, true, true)) {
            // Read keys in [0..599] (opens L0) AND keys in [600..1199] (not in L0, opens L1)!
            for (int k = 0; k < 1_200; k += 150) {
                var r = reader.readVersion("a", hexKey(k), 10L);
                assertNotNull(r);
                assertEquals(hexVal(k), r.value());
            }
            var entry = LayoutCache.acquire(new LayoutCache.Scope(meta.location(), "defer-purge", catalog.storageId(), "a"),
                    shard, "hold-driver", meta, IoExecutor.POOL, cache);
            try {
                // Hold the older snapshot BEFORE Lower retires both l0Run and l1Run!
                var heldSnap = entry.cachedAndHold(System.nanoTime());
                long runsPurgedBefore = ProcessMetrics.retiredRunsPurged.sum();
                long blocksPurgedBefore = ProcessMetrics.retiredBlocksPurged.sum();
                long liveBefore = cache.liveResourceBytes();

                var sst2 = buildSst(1_200);
                var l1NextId = UUID.randomUUID();
                var l1NextTmp = temp.newFile("l1-next.sst").toPath();
                Files.write(l1NextTmp, sst2.data());
                objects.put(ReliveClient.objectName(catalog.storageId(), l1NextId), l1NextTmp);
                var l1Next = new Layout.Run(l1NextId, 1, sst2.meta().bytes(), sst2.rows(),
                        sst2.meta().bounds().lower(), sst2.meta().bounds().upper(),
                        sst2.meta().minTs(), sst2.meta().maxTs(), 0);
                meta.land(shard, new LayoutEvent.Lower(UUID.randomUUID(), UUID.randomUUID(),
                        List.of(l0Id), List.of(l1Id), List.of(l1Next), 1));
                entry.fresh(System.nanoTime());

                // While heldSnap is active, neither L0 nor L1 retired runs may be purged!
                assertEquals("Retired runs must wait for held snapshot",
                        runsPurgedBefore, ProcessMetrics.retiredRunsPurged.sum());
                assertEquals("Retired blocks must wait for held snapshot",
                        blocksPurgedBefore, ProcessMetrics.retiredBlocksPurged.sum());
                assertEquals(liveBefore, cache.liveResourceBytes());

                // Unhold the older snapshot -> BOTH retired L0 and L1 must be purged immediately!
                entry.unhold(heldSnap);
                assertEquals("Both retired L0 and L1 runs must purge on unhold",
                        runsPurgedBefore + 2, ProcessMetrics.retiredRunsPurged.sum());
                assertTrue("Retired blocks from L0+L1 must purge on unhold",
                        ProcessMetrics.retiredBlocksPurged.sum() > blocksPurgedBefore);
                assertTrue("liveResourceBytes must drop after purge", cache.liveResourceBytes() < liveBefore);
                assertFalse("Purge must not trip eviction cooldown", cache.hasRecentBlockEviction(System.nanoTime()));
            } finally {
                entry.release("hold-driver");
            }
        }
    }

    @Test public void s3ObjectStoreConcurrentPoolAcquireCloseAndLockFreeVerify() throws Exception {
        var created = new AtomicInteger();
        var closedCount = new AtomicInteger();
        var data = new byte[16_384];
        new Random(19).nextBytes(data);
        var etagRef = new AtomicReference<>("etag-v1");
        var totalLenRef = new AtomicLong(data.length);

        java.util.function.Supplier<S3Client> mockFactory = () -> {
            created.incrementAndGet();
            var stopped = new AtomicBoolean();
            return new S3Client() {
                @Override public String serviceName() { return "s3"; }
                @Override public void close() {
                    assertTrue("S3Client must only close once", stopped.compareAndSet(false, true));
                    closedCount.incrementAndGet();
                }
                @Override public ResponseInputStream<GetObjectResponse> getObject(Consumer<GetObjectRequest.Builder> cfg) {
                    if (stopped.get()) throw new IllegalStateException("closed");
                    var b = GetObjectRequest.builder();
                    cfg.accept(b);
                    var req = b.build();
                    var parts = req.range().substring("bytes=".length()).split("-");
                    int s = Integer.parseInt(parts[0]), e = Integer.parseInt(parts[1]);
                    var resp = GetObjectResponse.builder().eTag(etagRef.get())
                            .contentRange("bytes " + s + "-" + e + "/" + totalLenRef.get()).build();
                    return new ResponseInputStream<>(resp, new ByteArrayInputStream(data, s, e - s + 1));
                }
            };
        };

        var ep = URI.create("https://s3.us-east-2.example.invalid");
        String secret = "conc-secret-" + UUID.randomUUID();
        var pool = Executors.newFixedThreadPool(12);
        try {
            var tasks = new ArrayList<Callable<Void>>();
            for (int t = 0; t < 12; t++) {
                tasks.add(() -> {
                    for (int iter = 0; iter < 150; iter++) {
                        try (var s = S3ObjectStore.connectPooled(ep, "us-east-2", false, "ak", secret, null,
                                "bkt", "pfx", mockFactory)) {
                            var in = s.open("obj.sst", data.length);
                            assertEquals(256, in.read(256, (iter * 16) % 4096).remaining());
                        }
                    }
                    return null;
                });
            }
            for (var f : pool.invokeAll(tasks)) f.get(15, TimeUnit.SECONDS);
        } finally {
            pool.shutdownNow();
        }
        assertTrue(created.get() >= 1);
        assertEquals("Every created pooled S3Client must close cleanly", created.get(), closedCount.get());

        // Lock-free verify() on an already-bound opener input MUST still catch ETag mutation and length mismatch.
        try (var s = S3ObjectStore.connectPooled(ep, "us-east-2", false, "ak", secret, null, "bkt", "pfx", mockFactory)) {
            var in = s.open("obj.sst", data.length);
            assertEquals(512, in.read(512, 0).remaining()); // binds etag-v1
            etagRef.set("etag-v2");
            assertThrows("ETag mutation must fail on lock-free verify()", IOException.class, () -> in.read(512, 512));
            etagRef.set("etag-v1");
            totalLenRef.set(data.length + 1);
            assertThrows("Content-Range length mismatch must fail on lock-free verify()",
                    IOException.class, () -> in.read(512, 512));
            totalLenRef.set(data.length);
            assertEquals(512, in.read(512, 512).remaining());
        }
        assertEquals(created.get(), closedCount.get());
    }

    @Test public void readCacheConcurrentSpeculativeAccountingStressTest() throws Exception {
        // Tight cache (512 KiB) so evictions, speculative batches, coalesced claims, overwrites, and purges all race!
        var cache = new ReadCache(512 * 1024);
        var hits = new AtomicInteger();
        var runIds = List.of("run-0", "run-1", "run-2", "run-3");

        final class MockSpecBlock implements ReadCache.SpeculativeBlock {
            final String runId;
            final long sz;
            final AtomicBoolean spec;
            MockSpecBlock(String runId, long sz, boolean speculative) {
                this.runId = runId;
                this.sz = sz;
                this.spec = new AtomicBoolean(speculative);
            }
            @Override public long bytes() { return sz; }
            @Override public Object runIdentity() { return runId; }
            @Override public boolean speculative() { return spec.get(); }
            @Override public Runnable detachSpeculativeHit() {
                return spec.compareAndSet(true, false) ? hits::incrementAndGet : null;
            }
            @Override public boolean dropSpeculative() {
                return spec.compareAndSet(true, false);
            }
        }

        var pool = Executors.newFixedThreadPool(8);
        try {
            var futures = new ArrayList<Future<Void>>();
            for (int t = 0; t < 8; t++) {
                int tid = t;
                futures.add(pool.submit(() -> {
                    var rng = new Random(1000L + tid);
                    for (int iter = 0; iter < 1_500; iter++) {
                        String run = runIds.get(rng.nextInt(runIds.size()));
                        int base = rng.nextInt(32);
                        int op = rng.nextInt(6);
                        if (op < 2) {
                            // Speculative aligned-tile batch load racing with claims and evictions
                            var keys = new ArrayList<Object>(4);
                            var vals = new ArrayList<ReadCache.Sized>(4);
                            for (int j = 0; j < 4; j++) {
                                String k = run + ":" + (base + j);
                                boolean claimed = j == 0 ? (cache.claim(k) == null) : cache.tryClaimSpeculative(k);
                                if (claimed) {
                                    if (j > 0 && cache.releaseSpeculativeIfCached(k)) continue;
                                    keys.add(k);
                                    vals.add(new MockSpecBlock(run, 16 * 1024, j > 0));
                                }
                            }
                            if (!keys.isEmpty()) cache.loadedBatch(keys, vals);
                        } else if (op == 2) {
                            // Foreground reader: probe -> claim -> join or load
                            String k = run + ":" + base;
                            if (cache.block(k) == null) {
                                CompletableFuture<ReadCache.Sized> f = cache.claim(k);
                                if (f != null) {
                                    assertNotNull(f.get(5, TimeUnit.SECONDS));
                                } else {
                                    cache.loaded(k, new MockSpecBlock(run, 16 * 1024, false));
                                }
                            }
                        } else if (op == 3) {
                            // Direct putBlock overwrite (speculative & demanded)
                            String k = run + ":" + base;
                            cache.putBlock(k, new MockSpecBlock(run, 16 * 1024, rng.nextBoolean()));
                        } else if (op == 4) {
                            // Foreground hit probe
                            cache.block(run + ":" + base);
                        } else {
                            // Retired run purge racing concurrently with all of the above
                            cache.purgeRuns(Set.of(run));
                        }
                        assertTrue("speculativeBlockBytes must never go negative",
                                cache.speculativeBlockBytes() >= 0L);
                    }
                    return null;
                }));
            }
            for (var f : futures) f.get(20, TimeUnit.SECONDS);
        } finally {
            pool.shutdownNow();
        }
        // Purge all 4 runs at quiescence: speculativeBlockBytes MUST return to EXACTLY 0!
        cache.purgeRuns(runIds);
        assertEquals("Zero drift/leak in speculativeBlockBytes after concurrent stress",
                0L, cache.speculativeBlockBytes());
        assertTrue("Expected concurrent speculative hits to be credited", hits.get() > 0);
    }
}
