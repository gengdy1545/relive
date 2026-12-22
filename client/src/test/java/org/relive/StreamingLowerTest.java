package org.relive;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.*;

public class StreamingLowerTest {
    @Rule public TemporaryFolder temporary = new TemporaryFolder();
    private final UUID storage = UUID.randomUUID();
    private final Store store = new Store();
    private final List<Layout.Run> runs = new ArrayList<>();
    private final TreeMap<SortedRun.Row, String> expected = new TreeMap<>();

    static final class Store extends MemoryObjectStore {
        int opened, live, peak, failAt;
        @Override public SortedRun.Input open(String key, long bytes) throws IOException {
            if (++opened == failAt) throw new IOException("late open failed");
            var in = super.open(key, bytes);
            peak = Math.max(peak, ++live);
            return new SortedRun.Input() {
                boolean closed;
                @Override public long size() throws IOException { return in.size(); }
                @Override public ByteBuffer read(int size, long offset) throws IOException {
                    assertFalse(closed);
                    return in.read(size, offset);
                }
                @Override public void close() throws IOException {
                    assertFalse(closed);
                    closed = true;
                    live--;
                    in.close();
                }
            };
        }
    }

    private void file(int level, String first, String last, long ts, String value) throws IOException {
        var id = UUID.randomUUID();
        var data = List.of(new SortedRun.Row(first, ts, value), new SortedRun.Row(last, ts, "ee"));
        var iterator = data.iterator();
        Path path = temporary.getRoot().toPath().resolve(storage.toString()).resolve(id + ".sst");
        var written = SortedRun.writeFile(path, () -> iterator.hasNext() ? iterator.next() : null, data.size());
        if (level == 1) {
            store.put(ReliveClient.objectName(storage, id), path);
            Files.delete(path);
        }
        runs.add(new Layout.Run(id, level, written.bytes(), data.size(), first, last, ts, ts));
        for (var row : data) expected.put(row, row.value());
    }

    private void prepare() throws IOException {
        Files.createDirectory(temporary.getRoot().toPath().resolve(storage.toString()));
        for (int i = 0; i < 30; i++) file(1, "%02x".formatted(4 * i), "%02x".formatted(4 * i + 2), 1, "ab");
        Collections.reverse(runs);
        file(0, "04", "12", 3, null);
        file(0, "03", "12", 2, "bb");
        file(0, "08", "0a", 1, "ab"); // Identical copies of both L1 rows.
    }

    private List<Layout.Run> lower(String from, String to) throws IOException {
        var work = new MaintenanceDispatch.Work(1, UUID.randomUUID(), storage, "a", 1, "", "",
                ReliveClientConfig.Maintenance.DEFAULTS, List.of(), runs, from, to);
        var root = temporary.getRoot().toPath();
        return new MaintenanceWorker(work, root, root, store,
                System.nanoTime() + TimeUnit.SECONDS.toNanos(15), false).execute().outputs();
    }

    private void verify(String from, String to) throws IOException {
        var out = lower(from, to);
        assertEquals(0, store.live);
        assertEquals(1, store.peak);
        var actual = new ArrayList<SortedRun.Row>();
        for (var ref : out) {
            try (var run = new SortedRun(store.open(ReliveClient.objectName(storage, ref.id()), ref.bytes()))) {
                var rows = run.rows(null, false, null, false, false);
                for (var r = rows.next(); r != null; r = rows.next()) actual.add(r);
            }
        }
        assertEquals(expected.keySet().stream().filter(r -> (from == null || r.key().compareTo(from) >= 0)
                && (to == null || r.key().compareTo(to) < 0)).toList(), actual);
    }

    @Test public void oneObjectAtATimeAcrossUnorderedFilesAndWorkerBounds() throws IOException {
        prepare();
        verify(null, null);
        verify("03", "12");
        verify("05", "06");
    }

    @Test public void failedLaterOpenReleasesEarlierInputs() throws IOException {
        prepare();
        store.failAt = 17;
        var error = assertThrows(IOException.class, () -> lower(null, null));
        assertTrue(error.getMessage(), error.getMessage().contains("late open failed"));
        assertEquals(0, store.live);
        assertEquals(1, store.peak);
    }

    @Test public void mergeValidatesButDoesNotRetainBloomWords() throws IOException {
        Files.createDirectory(temporary.getRoot().toPath().resolve(storage.toString()));
        file(1, "03", "06", 1, null);
        var ref = runs.get(0);
        var key = ReliveClient.objectName(storage, ref.id());
        try (var query = new SortedRun(store.open(key, ref.bytes()));
             var merge = SortedRun.forMerge(store.open(key, ref.bytes()))) {
            // One 512-bit filter. A missing filter must never exclude any key.
            assertEquals(64, query.weight() - merge.weight());
            assertTrue(query.mayContain("03"));
            assertTrue(merge.mayContain("03"));
            assertTrue(merge.mayContain("06"));
            assertTrue(merge.mayContain("ff"));
            assertFalse(query.mayContain("ff"));
            var rows = merge.rows(null, true, null, false, false);
            assertEquals(new SortedRun.Row("03", 1, null), rows.next());
            assertEquals(new SortedRun.Row("06", 1, "ee"), rows.next());
            assertNull(rows.next());
        }
        byte[] bytes = store.objects.get(key);
        bytes[bytes.length - 25] ^= 1; // Last Bloom byte, just before the footer.
        var error = assertThrows(IOException.class, () -> lower(null, null));
        assertTrue(error.getMessage(), error.getMessage().contains("directory checksum"));
        assertEquals(0, store.live);
    }

    @Test public void mismatchedEqualVersionsStillFailAndReleaseInputs() throws IOException {
        prepare();
        file(0, "04", "06", 1, "aa");
        var error = assertThrows(IOException.class, () -> lower(null, null));
        assertTrue(error.getMessage(), error.getMessage().contains("Conflicting values"));
        assertEquals(0, store.live);
    }

    @Test public void rejectOverlappingLevelOneBeforeReading() throws IOException {
        prepare();
        file(1, "02", "03", 4, "aa");
        assertThrows(IOException.class, () -> lower(null, null));
        assertEquals(0, store.opened);
    }

    @Test public void rejectHiddenTombstoneBeforeSeekingToWorkerCut() throws IOException {
        Files.createDirectory(temporary.getRoot().toPath().resolve(storage.toString()));
        file(1, "03", "06", 1, null);
        var ref = runs.get(0);
        runs.set(0, new Layout.Run(ref.id(), 1, ref.bytes(), 2, "04", "06", 1, 1));
        // Another row at 06 would make the result nonempty even after losing the delete.
        assertThrows(IOException.class, () -> lower("04", null));
        assertEquals(0, store.live);
    }

    @Test public void rejectHiddenLastRowAtExclusiveCutAndBadDirectoryStats() throws IOException {
        Files.createDirectory(temporary.getRoot().toPath().resolve(storage.toString()));
        for (int level : new int[]{0, 1}) {
            runs.clear();
            file(level, "03", "06", 1, null);
            var ref = runs.get(0);
            for (var bad : List.of(
                    new Layout.Run(ref.id(), level, ref.bytes(), 2, "03", "05", 1, 1),
                    new Layout.Run(ref.id(), level, ref.bytes(), 3, "03", "06", 1, 1),
                    new Layout.Run(ref.id(), level, ref.bytes(), 2, "03", "06", 1, 2))) {
                runs.set(0, bad);
                assertThrows(bad.toString(), IOException.class, () -> lower(null, "06"));
                assertThrows(bad.toString(), IOException.class, () -> lower("04", "06"));
                assertEquals(0, store.live);
            }
        }
    }
}
