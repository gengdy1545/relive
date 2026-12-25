package org.relive;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.Assert.*;

public class SealedPointScannerTest {
    @Rule public TemporaryFolder temporary = new TemporaryFolder();

    private Layout.Segment writeSegment(Path dir, UUID id, List<List<SortedRun.Row>> records) throws IOException {
        var writer = SegmentWriter.create(dir, id);
        try {
            for (var rec : records) {
                var sorted = new java.util.TreeMap<SortedRun.Row, SortedRun.Row>();
                for (var row : rec) sorted.put(row, row);
                long minTs = rec.stream().mapToLong(SortedRun.Row::ts).min().orElseThrow();
                long maxTs = rec.stream().mapToLong(SortedRun.Row::ts).max().orElseThrow();
                writer.append(SegmentFormat.encode(sorted.values()), sorted.size(), minTs, maxTs,
                        sorted.firstKey().key(), sorted.lastKey().key(), new ClientMetrics());
            }
            var seal = writer.sealed();
            return new Layout.Segment(id, "test", Layout.State.SEALED, 0, 0, 1,
                    seal.length(), seal.rows(), seal.minTs(), seal.maxTs(), seal.lower(), seal.upper());
        } finally {
            writer.close();
        }
    }

    @Test public void multiChunkBoundaryRecordsLargeRecordsTombstonesAndEmptyValues() throws Exception {
        Path dir = temporary.newFolder("scan-multi").toPath();
        UUID id = UUID.randomUUID();
        String bigVal = "cd".repeat(12_000); // 12 KiB binary value -> record > 4 KiB chunk size!
        var records = List.of(
                List.of(new SortedRun.Row("01", 1, "aa"), new SortedRun.Row("02", 5, bigVal)),
                List.of(new SortedRun.Row("01", 10, null), new SortedRun.Row("03", 12, "")),
                List.of(new SortedRun.Row("01", 20, ""), new SortedRun.Row("ff", 25, "ee"))
        );
        var seg = writeSegment(dir, id, records);
        Path path = SegmentWriter.path(dir, id);
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);

        // Force tiny 4 KiB chunk size so records straddle boundaries AND bigVal exceeds chunk size!
        var out = SealedPointScanner.scan(path, null, seg, 500, new CfsIo(), true,
                new String[]{"01", "02", "03", "04"}, 15L, deadline, 4096,
                l -> new SegmentFile(path, l, new CfsIo(), 500));
        assertEquals(new SortedRun.Row("01", 10, null), out[0]); // tombstone at ts=10 wins over ts=1, ts=20 excluded
        assertEquals(new SortedRun.Row("02", 5, bigVal), out[1]);
        assertEquals(new SortedRun.Row("03", 12, ""), out[2]);   // empty value distinguished from tombstone
        assertNull(out[3]);                                      // absent key

        var latest = SealedPointScanner.scan(path, null, seg, 500, new CfsIo(), true,
                new String[]{"01"}, 30L, deadline, 4096,
                l -> new SegmentFile(path, l, new CfsIo(), 500));
        assertEquals(new SortedRun.Row("01", 20, ""), latest[0]);
    }

    @Test public void detectsIntraSegmentConflictsIncludingOlderTimestampAndTombstoneVsEmpty() throws Exception {
        Path dir = temporary.newFolder("scan-conflict").toPath();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);

        // Conflict at older ts=5 even though ts=10 is the winning timestamp!
        UUID id1 = UUID.randomUUID();
        var seg1 = writeSegment(dir, id1, List.of(
                List.of(new SortedRun.Row("01", 5, "aa")),
                List.of(new SortedRun.Row("01", 10, "bb")),
                List.of(new SortedRun.Row("01", 5, "cc"))));
        Path path1 = SegmentWriter.path(dir, id1);
        assertThrows(SegmentView.Conflict.class, () -> SealedPointScanner.scan(path1, null, seg1, 500, new CfsIo(),
                true, new String[]{"01"}, 20L, deadline, 1024, l -> new SegmentFile(path1, l, new CfsIo(), 500)));

        // Tombstone (null) vs empty value ("") at identical ts=7 must fail as Conflict!
        UUID id2 = UUID.randomUUID();
        var seg2 = writeSegment(dir, id2, List.of(
                List.of(new SortedRun.Row("02", 7, null)),
                List.of(new SortedRun.Row("02", 7, ""))));
        Path path2 = SegmentWriter.path(dir, id2);
        assertThrows(SegmentView.Conflict.class, () -> SealedPointScanner.scan(path2, null, seg2, 500, new CfsIo(),
                true, new String[]{"02"}, 20L, deadline, 1024, l -> new SegmentFile(path2, l, new CfsIo(), 500)));
    }

    @Test public void validatesSealMetadataTransientBadRetryPersistentCorruptionAndDeadline() throws Exception {
        Path dir = temporary.newFolder("scan-valid").toPath();
        UUID id = UUID.randomUUID();
        var seg = writeSegment(dir, id, List.of(
                List.of(new SortedRun.Row("02", 5, "aa"), new SortedRun.Row("08", 9, "bb"))));
        Path path = SegmentWriter.path(dir, id);
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);

        // Expired deadline fails immediately.
        assertThrows(IOException.class, () -> SealedPointScanner.scan(path, null, seg, 500, new CfsIo(), true,
                new String[]{"02"}, 10L, System.nanoTime() - 1L, 4096, l -> new SegmentFile(path, l, new CfsIo(), 500)));

        // Transient corrupt page-cache read falls back to uncached read and succeeds!
        var corruptedOnce = new AtomicBoolean(false);
        byte[] raw = Files.readAllBytes(path);
        var localHandle = LocalSegments.register(UUID.randomUUID(), id, "demo", "a", "owner", path, seg.length());
        var recovered = SealedPointScanner.scan(path, localHandle, seg, 500, new CfsIo(), true, new String[]{"02"},
                10L, deadline, 4096, l -> new SegmentFile(path, l, new CfsIo(), 500) {
            @Override byte[] buffered(long from, long to) throws IOException {
                byte[] copy = Arrays.copyOfRange(raw, (int) from, (int) to);
                if (corruptedOnce.compareAndSet(false, true) && copy.length > 12) copy[12] ^= 0x55;
                return copy;
            }
            @Override byte[] uncached(long from, long to) {
                return Arrays.copyOfRange(raw, (int) from, (int) to);
            }
        });
        assertTrue(corruptedOnce.get());
        assertEquals(new SortedRun.Row("02", 5, "aa"), recovered[0]);

        // Seal mismatch checks: wrong rows, wrong minTs, wrong maxTs, wrong lower, wrong upper.
        var badSeals = List.of(
                new Layout.Segment(id, "t", Layout.State.SEALED, 0, 0, 1, seg.length(), seg.rows() + 1, seg.minTs(), seg.maxTs(), seg.lower(), seg.upper()),
                new Layout.Segment(id, "t", Layout.State.SEALED, 0, 0, 1, seg.length(), seg.rows(), seg.minTs() - 1, seg.maxTs(), seg.lower(), seg.upper()),
                new Layout.Segment(id, "t", Layout.State.SEALED, 0, 0, 1, seg.length(), seg.rows(), seg.minTs(), seg.maxTs() + 1, seg.lower(), seg.upper()),
                new Layout.Segment(id, "t", Layout.State.SEALED, 0, 0, 1, seg.length(), seg.rows(), seg.minTs(), seg.maxTs(), "03", seg.upper()),
                new Layout.Segment(id, "t", Layout.State.SEALED, 0, 0, 1, seg.length(), seg.rows(), seg.minTs(), seg.maxTs(), seg.lower(), "07"));
        for (var bad : badSeals) {
            var err = assertThrows(IOException.class, () -> SealedPointScanner.scan(path, null, bad, 500, new CfsIo(),
                    true, new String[]{"02"}, 10L, deadline, 4096, l -> new SegmentFile(path, l, new CfsIo(), 500)));
            assertTrue(err.getMessage(), err.getMessage().contains("differs from its seal"));
        }

        // Persistent on-disk CRC corruption throws Corrupt segment record.
        byte[] badDisk = raw.clone();
        badDisk[badDisk.length - 1] ^= 1;
        Files.write(path, badDisk);
        var err = assertThrows(IOException.class, () -> SealedPointScanner.scan(path, null, seg, 500, new CfsIo(),
                true, new String[]{"02"}, 10L, deadline, 4096, l -> new SegmentFile(path, l, new CfsIo(), 500)));
        assertTrue(err.getMessage(), err.getMessage().contains("Corrupt segment record"));

        // 1-3 corrupt trailing bytes before finalLength must fail fast (< 2s) rather than looping until visibilityTimeout!
        byte[] withTail = Arrays.copyOf(raw, raw.length + 2);
        withTail[raw.length] = 0x12;
        withTail[raw.length + 1] = 0x34;
        Files.write(path, withTail);
        var badTailSeg = new Layout.Segment(id, "t", Layout.State.SEALED, 0, 0, 1, withTail.length, seg.rows(),
                seg.minTs(), seg.maxTs(), seg.lower(), seg.upper());
        long t0 = System.nanoTime();
        var tailErr = assertThrows(IOException.class, () -> SealedPointScanner.scan(path, null, badTailSeg, 10_000,
                new CfsIo(), true, new String[]{"02"}, 10L, deadline, 4096, l -> new SegmentFile(path, l, new CfsIo(), 10_000)));
        assertTrue(tailErr.getMessage(), tailErr.getMessage().contains("Corrupt segment record"));
        assertTrue("trailing 2-byte corruption must fail fast without waiting visibility timeout",
                TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0) < 2_000);
    }
}
