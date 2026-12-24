package org.relive;

import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.IOException;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.*;

public class Level1BloomDropTest {
    @Rule public TemporaryFolder temp = new TemporaryFolder();
    private MemoryMetaStore store;
    private ReliveClientConfig config;
    private UUID storage;
    private Path shardDir;
    private MetaStore.Shard shard;

    @Before public void setup() throws IOException {
        store = new MemoryMetaStore();
        var db = new ReliveClientConfig.Database("dynamodb", "unused", "ns",
                URI.create("http://127.0.0.1:1"), "us-east-1", null, null, null, 2000, 2);
        var obj = new ReliveClientConfig.ObjectStorage(URI.create("http://127.0.0.1:1"), "us-east-1",
                "bucket", "pfx", true, "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", null);
        config = new ReliveClientConfig(temp.getRoot().toPath(), "test", List.of("a"), db, 12, 500,
                SegmentFormat.MAX_PAYLOAD_BYTES, ReliveClientConfig.DEFAULT_SEGMENT_BYTES,
                ReliveClientConfig.DEFAULT_SEGMENT_ROWS, 30000, 64 << 20, 16 * 1024, obj,
                ReliveClientConfig.Maintenance.DEFAULTS);
        storage = ReliveClient.initialize(config, store).storageId();
        shard = new MetaStore.Shard("test", "a");
        shardDir = temp.getRoot().toPath().resolve(storage.toString());
        Files.createDirectories(shardDir);
    }

    private static final class Store implements ObjectStore {
        final Map<String, byte[]> files = new ConcurrentHashMap<>();
        final AtomicBoolean closed = new AtomicBoolean();
        final AtomicInteger reads = new AtomicInteger();

        @Override public void put(String name, Path file) throws IOException {
            files.put(name, Files.readAllBytes(file));
        }

        @Override public SortedRun.Input open(String name, long expectedBytes) throws IOException {
            byte[] data = files.get(name);
            if (data == null || data.length != expectedBytes) throw new IOException("Missing object: " + name);
            return view(data);
        }

        private SortedRun.Input view(byte[] data) {
            return new SortedRun.Input() {
                @Override public long size() { return data.length; }

                @Override public ByteBuffer read(int length, long offset) throws IOException {
                    if (closed.get()) throw new IOException("Reader closed");
                    reads.incrementAndGet();
                    return ByteBuffer.wrap(Arrays.copyOfRange(data, (int) offset, (int) offset + length));
                }

                @Override public SortedRun.Input forReader(ObjectStore objects) throws IOException {
                    return objects == Store.this ? this : ((Store) objects).view(data);
                }

                @Override public void close() {}
            };
        }

        @Override public void close() { closed.set(true); }
    }

    private Layout.Run publishL1(Store objects, int fileIndex, int keysPerFile, long gen) throws IOException {
        UUID id = UUID.randomUUID();
        Path file = temp.getRoot().toPath().resolve("l1-" + fileIndex + ".sst");
        int base = fileIndex * keysPerFile * 2;
        var rows = new ArrayList<SortedRun.Row>(keysPerFile + 2);
        for (int i = 0; i < keysPerFile; i++) {
            String key = "%08x".formatted(base + i * 2);
            if (i == 0) {
                // Historical overwrite + tombstone on the first key of each file.
                rows.add(new SortedRun.Row(key, 30, null));
                rows.add(new SortedRun.Row(key, 20, "bb"));
                rows.add(new SortedRun.Row(key, 10, "aa"));
            } else {
                rows.add(new SortedRun.Row(key, 10, "%04x".formatted(i & 0xffff)));
            }
        }
        var it = rows.iterator();
        var written = SortedRun.writeFile(file, () -> it.hasNext() ? it.next() : null, keysPerFile);
        objects.put(ReliveClient.objectName(storage, id), file);
        int hint = SortedRun.usableTail(written.tailBytes(), written.bytes()) ? written.tailBytes() : 0;
        var run = new Layout.Run(id, 1, written.bytes(), rows.size(), written.bounds().lower(),
                written.bounds().upper(), written.minTs(), written.maxTs(), hint);
        store.land(shard, new LayoutEvent.Lower(UUID.randomUUID(), UUID.randomUUID(), List.of(), List.of(), List.of(run), gen));
        return run;
    }

    private Layout.Run publishL0(int keyStart, int keys, long gen) throws IOException {
        UUID id = UUID.randomUUID();
        Path file = shardDir.resolve(id + ".sst");
        var rows = new ArrayList<SortedRun.Row>(keys);
        for (int i = 0; i < keys; i++) {
            rows.add(new SortedRun.Row("%08x".formatted(keyStart + i * 2), 15, "cc"));
        }
        var it = rows.iterator();
        var written = SortedRun.writeFile(file, () -> it.hasNext() ? it.next() : null, keys);
        var run = new Layout.Run(id, 0, written.bytes(), rows.size(), written.bounds().lower(),
                written.bounds().upper(), written.minTs(), written.maxTs());
        store.land(shard, new LayoutEvent.Flush(UUID.randomUUID(), UUID.randomUUID(), List.of(), List.of(run), gen));
        return run;
    }

    @Test public void droppingL1BloomEliminatesDirectoryReopenThrashingWhilePreservingSemantics() throws Exception {
        var objects = new Store();
        int files = 6, keysPerFile = 16_000;
        var published = new ArrayList<Layout.Run>();
        for (int f = 0; f < files; f++) published.add(publishL1(objects, f, keysPerFile, f + 1L));

        // 16,000 keys * 32 bits = 64 KiB Bloom per L1 (~384 KiB across 6 files, plus ~12 KiB sparse dir).
        // A 320 KiB cache (7/8 = 280 KiB) overflows with Bloom retained, forcing reopens, but holds all 6
        // Bloom-dropped directories (~72 KiB) with >240 KiB left for cached data blocks.
        long budget = 320 * 1024;
        var controlCache = new ReadCache(budget);
        var dropCache = new ReadCache(budget);

        long controlOpens, dropOpens;
        try (var control = ReliveClient.openExisting(config, store, objects, true, controlCache, false);
             var dropped = ReliveClient.openExisting(config, store, objects, true, dropCache, true)) {
            for (int round = 0; round < 3; round++) {
                for (int f = 0; f < files; f++) {
                    String firstKey = "%08x".formatted(f * keysPerFile * 2);
                    String midKey = "%08x".formatted(f * keysPerFile * 2 + 200);
                    // Verify historical versions, tombstones, and live keys match exactly.
                    assertEquals(control.readVersion("a", firstKey, 10), dropped.readVersion("a", firstKey, 10));
                    assertEquals("aa", dropped.readVersion("a", firstKey, 10).value());
                    assertEquals(control.readVersion("a", firstKey, 20), dropped.readVersion("a", firstKey, 20));
                    assertEquals("bb", dropped.readVersion("a", firstKey, 20).value());
                    assertEquals(control.readVersion("a", firstKey, 30), dropped.readVersion("a", firstKey, 30));
                    assertNull(dropped.readVersion("a", firstKey, 30).value());
                    assertEquals(control.readVersion("a", midKey, 30), dropped.readVersion("a", midKey, 30));
                    // Wait past ReadCache's 50 ms trim interval so idle eviction runs realistically.
                    Thread.sleep(60);
                }
            }
            controlOpens = control.stats().reads().get("level1_opens");
            dropOpens = dropped.stats().reads().get("level1_opens");
        }
        assertTrue("Control should thrash and reopen L1 directories (opens=" + controlOpens + ")", controlOpens > files);
        assertEquals("Dropping L1 Bloom should keep all 6 directories resident with zero reopens", files, dropOpens);
        assertEquals("Control resource cache overflows while Bloom-dropped stays well below budget",
                (long) files, dropCache.snapshot().get("open_resources"));
        assertTrue((Long) dropCache.snapshot().get("resource_bytes") < 120 * 1024);
    }

    @Test public void l0RetainsBloomAndAbsentL1KeyPaysAtMostOneDataBlockRead() throws Exception {
        var objects = new Store();
        publishL1(objects, 0, 2_000, 1L);
        publishL0(0, 1_000, 2L);

        var controlCache = new ReadCache(16 << 20);
        var dropCache = new ReadCache(16 << 20);
        try (var control = ReliveClient.openExisting(config, store, objects, true, controlCache, false);
             var dropped = ReliveClient.openExisting(config, store, objects, true, dropCache, true)) {
            // Odd keys fall strictly inside [lower, upper] of both L0 and L1 but do not exist.
            String missing = "%08x".formatted(101);
            assertNull(control.readVersion("a", missing, 30));
            assertNull(dropped.readVersion("a", missing, 30));

            // L0 Bloom filter is still retained and rejects the missing key on both arms.
            assertEquals(1L, dropped.stats().reads().get("bloom_negative_level0").longValue());
            assertEquals(0L, dropped.stats().reads().get("searched_level0").longValue());

            // Control rejects L1 via Bloom (0 data reads); dropped pays exactly 1 cold data read on L1.
            assertEquals(1L, control.stats().reads().get("bloom_negative_level1").longValue());
            assertEquals(0L, control.stats().timings().get("level1_data_read")[0]);
            assertEquals(0L, dropped.stats().reads().get("bloom_negative_level1").longValue());
            assertEquals(1L, dropped.stats().reads().get("searched_level1").longValue());
            assertEquals(1L, dropped.stats().timings().get("level1_data_read")[0]);

            // Second lookup of the same absent key hits the cached block (0 extra L1 data reads).
            assertNull(dropped.readVersion("a", missing, 30));
            assertEquals(1L, dropped.stats().timings().get("level1_data_read")[0]);
        }
    }

    @Test public void corruptDiscardedL1BloomStillFailsDirectoryChecksum() throws Exception {
        var objects = new Store();
        var run = publishL1(objects, 0, 500, 1L);
        byte[] data = objects.files.get(ReliveClient.objectName(storage, run.id()));
        // Flip the last Bloom byte immediately before the 24-byte footer.
        data[data.length - 25] ^= 1;

        var cache = new ReadCache(16 << 20);
        try (var dropped = ReliveClient.openExisting(config, store, objects, true, cache, true)) {
            var error = assertThrows(IOException.class, () -> dropped.readVersion("a", "%08x".formatted(0), 30));
            assertTrue(error.getMessage(), error.getMessage().contains("directory checksum"));
        }
    }

    @Test public void bloomlessL1DirectorySurvivesOpenerCloseAcrossSharedCacheReaders() throws Exception {
        var storeA = new Store();
        var run = publishL1(storeA, 0, 2_000, 1L);
        var storeB = new Store();
        storeB.files.putAll(storeA.files);
        var shared = new ReadCache(16 << 20);

        try (var a = ReliveClient.openExisting(config, store, storeA, true, shared, true)) {
            assertEquals("aa", a.readVersion("a", "%08x".formatted(0), 10).value());
            assertEquals(1L, a.stats().reads().get("level1_opens").longValue());
        }
        assertTrue(storeA.closed.get());

        try (var b = ReliveClient.openExisting(config, store, storeB, true, shared, true)) {
            // Read a far key in an uncached block; B must reuse A's Bloom-less directory via B's own ObjectStore.
            String farKey = "%08x".formatted(1900 * 2);
            assertEquals("%04x".formatted(1900), b.readVersion("a", farKey, 30).value());
            assertEquals(0L, b.stats().reads().get("level1_opens").longValue());
            assertTrue(storeB.reads.get() >= 1);
            assertEquals(0L, run.bytes() == 0 ? 1 : 0);
        }
    }
}
