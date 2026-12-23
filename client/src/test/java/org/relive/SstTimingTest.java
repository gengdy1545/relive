package org.relive;

import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;

import static org.junit.Assert.*;

/** Exercises the real client, file cache and SortedRun with local files and an in-memory object store. */
public class SstTimingTest {
    @Rule public TemporaryFolder temporary = new TemporaryFolder();
    private final MemoryMetaStore store = new MemoryMetaStore();
    private final MetaStore.Shard shard = new MetaStore.Shard("demo", "a");
    private ReliveClientConfig config;
    private UUID storage;

    @Before public void initialize() throws IOException {
        var db = new ReliveClientConfig.Database("dynamodb", "unused", "ns", null, "us-east-1",
                null, null, null, 2000, 0);
        config = new ReliveClientConfig(temporary.getRoot().toPath(), "demo", List.of("a"), db, 12, 10);
        storage = ReliveClient.initialize(config, store).storageId();
    }

    private static String value(String key, long ts) {
        return key + (ts == 9 ? "aa" : "bb").repeat(4096);
    }

    private record Sizes(int open, int firstBlock, int allBlocks) {}

    /** Two blocks. A high key estimate forces a Bloom filter large enough for a second directory read. */
    private Sizes publish(int level, MemoryObjectStore objects, boolean largeDirectory) throws IOException {
        var id = UUID.randomUUID();
        var path = config.cfsRoot().resolve(storage.toString()).resolve(id + ".sst");
        var rows = new ArrayList<SortedRun.Row>();
        for (int i = 0; i < 3; i++) {
            String key = (level == 0 ? "1" : "2") + i;
            for (long ts : new long[]{9, 4}) rows.add(new SortedRun.Row(key, ts, value(key, ts)));
        }
        var it = rows.iterator();
        var written = SortedRun.writeFile(path, () -> it.hasNext() ? it.next() : null, largeDirectory ? 16384 : 3);
        var wire = ByteBuffer.wrap(Files.readAllBytes(path));
        int dir = Math.toIntExact(wire.getLong(wire.capacity() - 24));
        assertEquals(2, wire.getInt(dir));
        int first = 8 + wire.getInt(dir + 4 + 8) + 4; // file header, first block payload, CRC
        int open = largeDirectory ? wire.capacity() - dir : wire.capacity();
        assertEquals(largeDirectory, open > 65536);
        var run = new Layout.Run(id, level, written.bytes(), rows.size(), written.bounds().lower(),
                written.bounds().upper(), 4, 9);
        if (level == 0) {
            store.land(shard, new LayoutEvent.Flush(UUID.randomUUID(), UUID.randomUUID(), List.of(), List.of(run), 1));
        } else {
            objects.put(ReliveClient.objectName(storage, id), path);
            store.land(shard, new LayoutEvent.Lower(UUID.randomUUID(), UUID.randomUUID(), List.of(), List.of(), List.of(run), 2));
        }
        return new Sizes(open, first, dir);
    }

    private ReliveClient reader(MemoryObjectStore objects) throws IOException {
        return ReliveClient.openExisting(config, store, objects, true);
    }

    private static void point(ReliveClient reader, String key, long snapshot) throws IOException {
        var found = new ArrayList<Protocol.Entry>();
        var scan = new Protocol.Scan(key, true, key, true, false, 1);
        reader.stream("a", new Protocol.Read(snapshot, List.of(scan)), new ReliveClient.ReadSink() {
            @Override public void begin(long ts, int scans) { assertEquals(snapshot, ts); }
            @Override public void entry(int number, Protocol.Entry row) { found.add(row); }
        });
        long ts = snapshot >= 9 ? 9 : 4;
        assertEquals(List.of(new Protocol.Entry(key, ts, value(key, ts))), found);
    }

    private static void timing(ReliveClient.Stats stats, String stage, long calls, long failures, long bytes) {
        var coarse = stats.timings().get(stage);
        var fine = stats.fineTimings().get(stage);
        assertArrayEquals(stage, new long[]{calls, failures, bytes}, Arrays.copyOf(coarse, 3));
        assertEquals(stage, calls, fine[0]);
        assertEquals(stage, calls, Arrays.stream(fine, 3, fine.length).sum());
        assertTrue(stage, fine[1] >= fine[2] && fine[2] >= 0);
        assertTrue(stage, fine[1] >= coarse[3] * 1000 && fine[1] <= coarse[3] * 1000 + calls * 999);
        if (bytes > 0) assertTrue(stage, fine[1] > 0);
    }

    @Test public void openingPointReuseIsLimitedToEligibleObjectReads() throws Exception {
        var objects = new MemoryObjectStore();
        var local = publish(0, objects, false);
        var remote = publish(1, objects, false);
        try (var owner = reader(objects, true)) {
            point(owner, "11", 10);
            point(owner, "21", 10);
            timing(owner.stats(), "level0_data_read", 1, 0, local.firstBlock);
            timing(owner.stats(), "level1_open_read", 1, 0, remote.open);
            timing(owner.stats(), "level1_data_read", 0, 0, 0);
            point(owner, "22", 4);
            timing(owner.stats(), "level1_data_read", 1, 0, remote.allBlocks - remote.firstBlock);
        }
    }

    private ReliveClient reader(MemoryObjectStore objects, boolean reuse) throws IOException {
        String flag = "relive.experimental.openingPoints";
        String prior = System.setProperty(flag, Boolean.toString(reuse));
        try {
            return reader(objects);
        } finally {
            if (prior == null) System.clearProperty(flag);
            else System.setProperty(flag, prior);
        }
    }

    @Test public void mixedPointFirstAcrossVersionFenceWithReuse() throws Exception {
        mixedFence(true, true);
    }

    @Test public void mixedRangeFirstAcrossVersionFenceWithReuse() throws Exception {
        mixedFence(true, false);
    }

    @Test public void mixedPointFirstAcrossVersionFenceWithoutReuse() throws Exception {
        mixedFence(false, true);
    }

    @Test public void mixedRangeFirstAcrossVersionFenceWithoutReuse() throws Exception {
        mixedFence(false, false);
    }

    private void mixedFence(boolean reuse, boolean pointFirst) throws Exception {
        var objects = new MemoryObjectStore();
        var id = UUID.randomUUID();
        var path = temporary.getRoot().toPath().resolve(id + ".sst");
        var key = "ab".repeat(12);
        // The second block starts with the delete at 1. The last row of the first block wins at 2.
        int[] next = {513};
        var written = SortedRun.writeFile(path, () -> {
            if (next[0] == 0) return null;
            int ts = next[0]--;
            return new SortedRun.Row(key, ts, ts == 1 ? null : "");
        }, 513);
        objects.put(ReliveClient.objectName(storage, id), path);
        var run = new Layout.Run(id, 1, written.bytes(), 513, key, key, 1, 513);
        store.land(shard, new LayoutEvent.Lower(UUID.randomUUID(), UUID.randomUUID(), List.of(), List.of(),
                List.of(run), 1));

        var point = new Protocol.Scan(key, true, key, true, false, 1);
        var range = new Protocol.Scan(key, true, key + "00", true, false, 0);
        var scans = pointFirst ? List.of(point, range) : List.of(range, point);
        try (var client = reader(objects, reuse)) {
            for (long ts : new long[]{2, 1, 3}) {
                var found = new ArrayList<Protocol.Entry>();
                client.stream("a", new Protocol.Read(ts, scans), new ReliveClient.ReadSink() {
                    @Override public void begin(long snapshot, int count) {
                        assertEquals(ts, snapshot);
                        assertEquals(2, count);
                    }
                    @Override public void entry(int scan, Protocol.Entry row) {
                        assertEquals(found.size(), scan);
                        found.add(row);
                    }
                });
                var visible = new Protocol.Entry(key, ts, "");
                assertEquals(ts == 1 ? List.of() : List.of(visible, visible), found);
            }
            assertEquals(new Protocol.Entry(key, 1, null), client.readVersion("a", key, 1));
        }
    }

    @Test public void openingRangesIncludeTheWholeTailAndContinuationWhileHitsNeedNoInput() throws Exception {
        var objects = new MemoryObjectStore();
        var file = publish(0, objects, false);
        var object = publish(1, objects, true);
        try (var owner = reader(objects); var peer = reader(objects)) {
            point(owner, "11", 10);
            point(owner, "11", 4);
            var first = owner.stats();
            timing(first, "level0_size", 2, 0, 0);
            timing(first, "level0_open_read", 1, 0, file.open);
            timing(first, "level0_data_read", 1, 0, file.firstBlock);
            timing(first, "level1_open_read", 0, 0, 0);
            assertEquals(file.open + file.firstBlock, (long) first.reads().get("level0_read_bytes"));

            point(owner, "21", 5);
            point(peer, "21", 9);
            point(peer, "22", 4); // shared input, new block charged to owner
            var stats = owner.stats();
            timing(stats, "level1_size", 2, 0, 0);
            timing(stats, "level1_open_read", 2, 0, object.open);
            timing(stats, "level1_data_read", 2, 0, object.allBlocks);
            assertEquals(4, (long) stats.reads().get("level1_reads"));
            assertEquals(object.open + object.allBlocks, (long) stats.reads().get("level1_read_bytes"));
            timing(peer.stats(), "level1_open_read", 0, 0, 0);
            timing(peer.stats(), "level1_data_read", 0, 0, 0);
            assertEquals(0, peer.stats().runOpens());
        }
    }

    @Test public void aLargeFileDirectoryAndSmallObjectAreTimedByPurposeOnEitherLevel() throws Exception {
        var objects = new MemoryObjectStore();
        var file = publish(0, objects, true);
        var object = publish(1, objects, false);
        try (var client = reader(objects, false)) {
            point(client, "11", 9);
            point(client, "21", 4);
            var stats = client.stats();
            timing(stats, "level0_open_read", 2, 0, file.open);
            timing(stats, "level0_data_read", 1, 0, file.firstBlock);
            timing(stats, "level1_open_read", 1, 0, object.open);
            timing(stats, "level1_data_read", 1, 0, object.firstBlock);
        }
    }

    private enum Fault { SIZE, CONTINUATION, MISSING, SHORT, CORRUPT }

    private static MemoryObjectStore faulty(Fault fault) {
        return new MemoryObjectStore() {
            @Override public SortedRun.Input open(String key, long length) throws IOException {
                var source = super.open(key, length);
                return new SortedRun.Input() {
                    int reads;
                    @Override public long size() throws IOException {
                        if (fault == Fault.SIZE) throw new IOException("size failed");
                        return source.size();
                    }
                    @Override public ByteBuffer read(int length, long offset) throws IOException {
                        if (++reads == 2 && fault == Fault.CONTINUATION) throw new IOException("directory failed");
                        var data = source.read(length, offset);
                        if (reads == 3) {
                            if (fault == Fault.MISSING) return null;
                            if (fault == Fault.SHORT) data.limit(length - 1);
                            if (fault == Fault.CORRUPT) data.put(20, (byte) ~data.get(20));
                        }
                        return data;
                    }
                    @Override public void close() throws IOException { source.close(); }
                };
            }
        };
    }

    @Test public void sizeFailureDoesNotCountAsARange() throws Exception {
        var objects = faulty(Fault.SIZE);
        publish(1, objects, true);
        try (var client = reader(objects)) {
            assertThrows(IOException.class, () -> point(client, "21", 9));
            timing(client.stats(), "level1_size", 1, 1, 0);
            timing(client.stats(), "level1_open_read", 0, 0, 0);
            timing(client.stats(), "level1_data_read", 0, 0, 0);
        }
    }

    @Test public void failedDirectoryContinuationCountsTheSuccessfulTailOnlyForBytes() throws Exception {
        var objects = faulty(Fault.CONTINUATION);
        publish(1, objects, true);
        try (var client = reader(objects)) {
            assertThrows(IOException.class, () -> point(client, "21", 9));
            timing(client.stats(), "level1_open_read", 2, 1, 65536);
            timing(client.stats(), "level1_data_read", 0, 0, 0);
        }
    }

    private void checkBadBlock(Fault fault) throws Exception {
        var objects = faulty(fault);
        var object = publish(1, objects, true);
        try (var client = reader(objects)) {
            assertThrows(IOException.class, () -> point(client, "21", 9));
            var stats = client.stats();
            timing(stats, "level1_open_read", 2, 0, object.open);
            int bytes = fault == Fault.MISSING ? 0 : object.firstBlock - (fault == Fault.SHORT ? 1 : 0);
            timing(stats, "level1_data_read", 1, fault == Fault.CORRUPT ? 0 : 1, bytes);
            assertEquals(object.open + bytes, (long) stats.reads().get("level1_read_bytes"));
        }
    }

    @Test public void missingBlockIsAFailedCall() throws Exception { checkBadBlock(Fault.MISSING); }
    @Test public void shortBlockCountsOnlyReturnedBytes() throws Exception { checkBadBlock(Fault.SHORT); }
    @Test public void checksumFailureFollowsASuccessfulInputCall() throws Exception { checkBadBlock(Fault.CORRUPT); }
}
