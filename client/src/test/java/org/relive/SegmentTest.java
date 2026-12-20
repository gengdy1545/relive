package org.relive;

import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Executor;

import static java.nio.file.StandardOpenOption.WRITE;
import static org.junit.Assert.*;

public class SegmentTest {
    private static final Executor IO = IoExecutor.POOL;
    private static final int VISIBILITY = 200;
    @Rule public TemporaryFolder temporary = new TemporaryFolder(Path.of("build").toFile().isDirectory()
            ? Path.of("build").toFile() : null);
    private final ClientMetrics metrics = new ClientMetrics();
    private Path directory;
    private UUID id;

    @Before public void initialize() throws IOException {
        directory = temporary.newFolder().toPath();
        id = UUID.randomUUID();
    }

    private static List<SortedRun.Row> rows(Object... values) {
        var rows = new ArrayList<SortedRun.Row>();
        for (int i = 0; i < values.length; i += 3) rows.add(new SortedRun.Row((String) values[i], (int) values[i + 1], (String) values[i + 2]));
        return rows;
    }

    private static byte[] record(Object... values) { return SegmentFormat.encode(rows(values)); }

    /** Appends one record of the rows with the statistics a client computes for its request. */
    private void append(SegmentWriter writer, Object... values) throws IOException {
        var rows = rows(values);
        writer.append(SegmentFormat.encode(rows), rows.size(), rows.stream().mapToLong(SortedRun.Row::ts).min().orElseThrow(),
                rows.stream().mapToLong(SortedRun.Row::ts).max().orElseThrow(),
                rows.stream().map(SortedRun.Row::key).min(String::compareTo).orElseThrow(),
                rows.stream().map(SortedRun.Row::key).max(String::compareTo).orElseThrow(), metrics);
    }

    private SegmentView view() { return new SegmentView(SegmentWriter.path(directory, id), null, null, false, VISIBILITY, IO, new CfsIo(), true); }

    private void refresh(SegmentView view) throws IOException { Futures.join(view.refresh()); }

    private static SortedRun.Row newest(SegmentView view, String key, long ts) { return view.newest(key, ts); }

    private static List<SortedRun.Row> visible(SegmentView view, long ts, boolean descending) throws IOException {
        var rows = new ArrayList<SortedRun.Row>();
        var source = view.visible(new Protocol.Scan(null, false, null, false, descending, 0), ts);
        for (SortedRun.Row row; (row = source.next()) != null; ) rows.add(row);
        return rows;
    }

    private void write(byte[]... parts) throws IOException {
        try (var channel = FileChannel.open(SegmentWriter.path(directory, id), WRITE)) {
            long position = channel.size();
            for (byte[] part : parts) position += channel.write(ByteBuffer.wrap(part), position);
            channel.force(true);
        }
    }

    private SegmentWriter writer() throws IOException { return SegmentWriter.create(directory, id); }

    /** Record {@code n} of the concurrency tests: keys 0000–0007 at timestamp n, key 0005 deleted when n is a multiple of 3. */
    private static byte[] generation(int n) {
        var rows = new ArrayList<SortedRun.Row>();
        for (int k = 0; k < 8; k++)
            rows.add(new SortedRun.Row(String.format("%04d", k), n, k == 5 && n % 3 == 0 ? null : String.format("%08x", n)));
        return SegmentFormat.encode(rows);
    }

    /**
     * A writer in "another process" appends whole records, each half at a time, while readers fix bounds and another
     * reader keeps extending the shared view. Each record holds every key at one timestamp, so the rows a fixed
     * bound selects all come from its last record, in every direction and limit, however far the view has grown since;
     * bounds fall on record boundaries and never move backwards; after the writer stops, a read reaches the end.
     */
    @Test public void queryBoundsStayWholeWhileTheSharedViewGrows() throws Exception {
        var path = SegmentWriter.path(directory, id);
        Files.write(path, SegmentFormat.MAGIC);
        int records = 300;
        // Record ends, and the last record before each: a record with the deletion is shorter.
        var ends = new java.util.HashMap<Long, Integer>();
        long offset = SegmentFormat.HEADER_BYTES;
        ends.put(offset, 0);
        for (int n = 1; n <= records; n++) ends.put(offset += generation(n).length, n);
        long end = offset;
        var view = view();
        var failure = new java.util.concurrent.atomic.AtomicReference<Throwable>();
        var done = new java.util.concurrent.atomic.AtomicBoolean();
        var appender = new Thread(() -> {
            try (var channel = FileChannel.open(path, WRITE)) {
                long position = SegmentFormat.HEADER_BYTES;
                for (int n = 1; n <= records; n++) {
                    byte[] record = generation(n);
                    int half = record.length / 2;
                    channel.write(ByteBuffer.wrap(record, 0, half), position);
                    if (n % 7 == 0) Thread.sleep(1);
                    channel.write(ByteBuffer.wrap(record, half, record.length - half), position + half);
                    position += record.length;
                }
            } catch (Throwable error) { failure.compareAndSet(null, error); }
            finally { done.set(true); }
        });
        var growing = new Thread(() -> {
            try { while (!done.get()) Futures.join(view.refresh()); }
            catch (Throwable error) { failure.compareAndSet(null, error); }
        });
        var readers = new ArrayList<Thread>();
        for (int r = 0; r < 3; r++) readers.add(new Thread(() -> {
            try {
                long last = 0;
                var scans = List.of(new Protocol.Scan(null, false, null, false, false, 0),
                        new Protocol.Scan(null, false, null, false, true, 0), new Protocol.Scan("0002", true, "0006", false, false, 2));
                while (!done.get()) {
                    long bound = Futures.join(view.refresh());
                    assertTrue("bounds never move backwards", bound >= last);
                    assertTrue("a bound is a record boundary: " + bound, ends.containsKey(bound));
                    last = bound;
                    int n = ends.get(bound);
                    Thread.yield();
                    for (var scan : scans) {
                        var found = new ArrayList<Protocol.Entry>();
                        IndexReads.scan(scan, List.of(view.visible(scan, Long.MAX_VALUE, bound)), found::add);
                        for (var entry : found) assertEquals(scan + " at bound " + bound, n, entry.ts());
                        int expected = n == 0 ? 0 : scan.limit() > 0 ? 2 : n % 3 == 0 ? 7 : 8;
                        assertEquals(scan + " at bound " + bound, expected, found.size());
                    }
                    for (int k = 0; k < 8; k++) {
                        var row = view.newest(String.format("%04d", k), Long.MAX_VALUE, bound);
                        assertEquals(n == 0 ? null : (Long) (long) n, row == null ? null : row.ts());
                    }
                }
            } catch (Throwable error) { failure.compareAndSet(null, error); }
        }));
        appender.start();
        growing.start();
        readers.forEach(Thread::start);
        appender.join(30_000);
        growing.join(30_000);
        for (var reader : readers) reader.join(30_000);
        if (failure.get() != null) throw new AssertionError(failure.get());
        long deadline = System.nanoTime() + 5_000_000_000L;
        long bound;
        while ((bound = Futures.join(view.refresh())) < end) {
            assertTrue("reads reach the end once writes stop", System.nanoTime() < deadline);
            Thread.sleep(10);
        }
        assertEquals(end, bound);
        assertEquals(records, view.newest("0000", Long.MAX_VALUE, bound).ts());
    }

    /**
     * NFS WRITEs may arrive out of order: the second half of a record lands first, leaving a hole of zeros within the
     * file size. Uncached and same-mount readers stop at the record and read it once the hole is filled, though the size never
     * changes.
     */
    @Test public void aRecordFilledInBehindAnUnchangedSizeIsReadOnceComplete() throws Exception {
        var path = SegmentWriter.path(directory, id);
        Files.write(path, SegmentFormat.MAGIC);
        write(record("0001", 1, "aa"));
        long boundary = Files.size(path);
        byte[] second = record("0002", 2, "bb");
        int half = second.length / 2;
        try (var channel = FileChannel.open(path, WRITE)) {
            channel.write(ByteBuffer.wrap(second, half, second.length - half), boundary + half);
            channel.force(true);
        }
        long size = Files.size(path);
        for (boolean sameMount : new boolean[] {false, true}) {
            var view = new SegmentView(path, null, null, sameMount, VISIBILITY, IO, new CfsIo(), true);
            String readPath = sameMount ? "same_mount" : "uncached";
            assertEquals(readPath, boundary, (long) Futures.join(view.refresh()));
            assertEquals(readPath, boundary, (long) Futures.join(view.refresh()));
            try (var channel = FileChannel.open(path, WRITE)) {
                channel.write(ByteBuffer.wrap(second, 0, half), boundary);
                channel.force(true);
            }
            assertEquals(size, Files.size(path));
            long bound = Futures.join(view.refresh());
            if (bound < size) bound = Futures.join(view.refresh());
            assertEquals(readPath, size, bound);
            assertEquals(2, view.newest("0002", 9, bound).ts());
            view.close();
            // Put the hole back for the next I/O path.
            try (var channel = FileChannel.open(path, WRITE)) {
                channel.write(ByteBuffer.wrap(new byte[half]), boundary);
                channel.force(true);
            }
        }
    }

    @Test public void rowsRoundTripThroughTheBinaryEncoding() throws IOException {
        var rows = rows("00ab", 3, "ff00", "00ab", 2, "", "00ac", 9, null);
        var buffer = ByteBuffer.allocate(1024);
        for (var row : rows) RowCodec.encode(row, buffer);
        buffer.flip();
        for (var row : rows) assertEquals(row, RowCodec.decode(buffer));
        assertFalse(buffer.hasRemaining());
        var truncated = ByteBuffer.wrap(RowCodec.encode(rows.get(0)), 0, 8);
        assertThrows(IOException.class, () -> RowCodec.decode(truncated));
    }

    @Test public void refreshSeesOnlyForcedRecordsAndKeepsVersionsAndTombstones() throws Exception {
        try (var writer = writer()) {
            append(writer, "01", 1, "aa", "01", 2, "bb", "02", 2, "cc");
            var view = view();
            refresh(view);
            assertEquals("bb", newest(view, "01", 2).value());
            assertEquals("aa", newest(view, "01", 1).value());
            assertNull(newest(view, "01", 0));
            append(writer, "01", 3, null);
            refresh(view);
            assertNull(newest(view, "01", 3).value());
            assertEquals(List.of(new SortedRun.Row("01", 2, "bb"), new SortedRun.Row("02", 2, "cc")), visible(view, 2, false));
            assertEquals(List.of(new SortedRun.Row("02", 2, "cc"), new SortedRun.Row("01", 2, "bb")), visible(view, 2, true));
            view.close();
        }
    }

    @Test public void rangeEndpointsAndDirectionsMatchTheOrderedMap() throws Exception {
        try (var writer = writer()) {
            append(writer, "01", 1, "aa", "02", 1, "bb", "03", 1, "cc", "02", 4, "dd", "04", 1, "ee");
            var view = view();
            refresh(view);
            // Reference: the newest version at or below ts of each key inside the inclusive or exclusive bounds.
            var all = new ArrayList<SortedRun.Row>();
            for (var row : rows("01", 1, "aa", "02", 4, "dd", "03", 1, "cc", "04", 1, "ee")) all.add(row);
            for (boolean descending : new boolean[]{false, true})
                for (var bounds : List.of(new String[]{"01", "03"}, new String[]{"02", "04"}))
                    for (boolean lowerInclusive : new boolean[]{false, true})
                        for (boolean upperInclusive : new boolean[]{false, true}) {
                            var scan = new Protocol.Scan(bounds[0], lowerInclusive, bounds[1], upperInclusive, descending, 0);
                            var source = view.visible(scan, 5);
                            var actual = new ArrayList<SortedRun.Row>();
                            for (SortedRun.Row row; (row = source.next()) != null; ) actual.add(row);
                            var expected = new ArrayList<SortedRun.Row>();
                            for (var row : all) {
                                int low = row.key().compareTo(bounds[0]), high = row.key().compareTo(bounds[1]);
                                if ((low > 0 || low == 0 && lowerInclusive) && (high < 0 || high == 0 && upperInclusive)) expected.add(row);
                            }
                            if (descending) java.util.Collections.reverse(expected);
                            assertEquals(scan.toString(), expected, actual);
                        }
            view.close();
        }
    }

    @Test public void aRecordWithMissingBytesWaitsAndIsReadOnceItCompletes() throws Exception {
        try (var writer = writer()) {
            append(writer, "01", 1, "aa");
            byte[] partial = record("02", 2, "bb");
            write(java.util.Arrays.copyOf(partial, 5));
            var view = view();
            refresh(view);
            assertNull(newest(view, "02", 9));
            write(java.util.Arrays.copyOfRange(partial, 5, 9));
            refresh(view);
            assertNull(newest(view, "02", 9));
            write(java.util.Arrays.copyOfRange(partial, 9, partial.length));
            refresh(view);
            assertEquals("bb", newest(view, "02", 9).value());
            view.close();
        }
    }

    @Test public void aTornMiddlePageIsWaitedForWhenNothingFollows() throws Exception {
        try (var writer = writer()) {
            append(writer, "01", 1, "aa");
            byte[] torn = record("02", 2, "bb".repeat(5000));
            byte[] missing = torn.clone();
            java.util.Arrays.fill(missing, 100, 200, (byte) 0);
            write(missing);
            var view = view();
            refresh(view);
            assertNull(newest(view, "02", 9));
            try (var channel = FileChannel.open(SegmentWriter.path(directory, id), WRITE)) {
                channel.write(ByteBuffer.wrap(torn, 100, 100), SegmentFormat.HEADER_BYTES + record("01", 1, "aa").length + 100);
                channel.force(true);
            }
            refresh(view);
            assertEquals("bb".repeat(5000), newest(view, "02", 9).value());
            view.close();
        }
    }

    @Test public void corruptionBeforeAnAcknowledgedRecordIsReported() throws Exception {
        try (var writer = writer()) {
            append(writer, "01", 1, "aa");
            append(writer, "02", 2, "bb");
        }
        try (var channel = FileChannel.open(SegmentWriter.path(directory, id), WRITE)) {
            // Damage the first record's payload; the second, complete record proves the first was acknowledged.
            channel.write(ByteBuffer.wrap(new byte[]{0x7f}), SegmentFormat.HEADER_BYTES + 6);
            channel.force(true);
        }
        var view = view();
        var failure = assertThrows(IOException.class, () -> refresh(view));
        assertTrue(failure.getMessage(), failure.getMessage().contains("Corrupt segment record"));
        view.close();
    }

    @Test public void aHiddenRecordBoundaryIsReportedOnceMoreThanOneRecordFollows() throws Exception {
        try (var writer = writer()) {
            append(writer, "01", 1, "aa");
            // A zeroed length field, then more bytes than any single unfinished record could hold.
            write(new byte[8]);
            var view = view();
            refresh(view);
            assertEquals("aa", newest(view, "01", 9).value());
            write(new byte[SegmentFormat.MAX_PAYLOAD_BYTES]);
            refresh(view);
            write(new byte[1]);
            assertThrows(IOException.class, () -> refresh(view));
            view.close();
        }
    }

    @Test public void consecutiveCorruptRecordsBeforeAnAcknowledgedOneAreReported() throws Exception {
        try (var writer = writer()) {
            append(writer, "01", 1, "aa");
            append(writer, "02", 2, "bb");
            append(writer, "03", 3, "cc");
        }
        var path = SegmentWriter.path(directory, id);
        int first = record("01", 1, "aa").length, second = record("02", 2, "bb").length;
        byte[] original = Files.readAllBytes(path);
        var damaged = original.clone();
        damaged[SegmentFormat.HEADER_BYTES + 6] ^= 1;
        damaged[SegmentFormat.HEADER_BYTES + first + second - 2] ^= 1;
        Files.write(path, damaged);
        var view = view();
        // The third record proves both earlier ones were acknowledged.
        assertThrows(IOException.class, () -> refresh(view));
        view.close();
    }

    @Test public void aFailedCrcWithoutASuccessorIsTreatedAsUnfinished() throws Exception {
        try (var writer = writer()) {
            append(writer, "01", 1, "aa");
            byte[] torn = record("02", 2, "bb");
            torn[torn.length - 1] ^= 1;
            write(torn);
            var view = view();
            refresh(view);
            assertEquals("aa", newest(view, "01", 9).value());
            assertNull(newest(view, "02", 9));
            view.close();
        }
    }

    @Test public void sealingAPointViewChecksExtremaWithoutPromotion() throws Exception {
        long length;
        try (var writer = writer()) {
            append(writer, "80", 9, "00", "7f00", 4, "aa", "7f", 3, "ee", "80ff", 6, "bb");
            length = writer.durable();
        }
        var seal = new Layout.Segment(id, "writer", Layout.State.SEALED, 0, 1, 2, length, 4, 3, 9, "7f", "80ff");
        for (boolean warm : List.of(false, true)) {
            try (var view = view()) {
                if (warm) refresh(view);
                long before = ProcessMetrics.materializedRows.sum();
                view.loadThrough(seal);
                assertTrue(view.loadedThrough(seal));
                assertEquals(before, ProcessMetrics.materializedRows.sum());
                assertEquals("bb", newest(view, "80ff", 6).value());
                assertNull(newest(view, "80ff", 5));
                assertEquals("7f", view.visible(new Protocol.Scan(null, false, null, false, false, 0), 10).next().key());
                assertEquals("00", newest(view, "80", 9).value());
            }
        }
        for (var bounds : List.of(List.of("7e", "80ff"), List.of("7f00", "80ff"),
                List.of("7f", "80"), List.of("7f", "81"))) {
            try (var view = view()) {
                var falseSeal = new Layout.Segment(id, "writer", Layout.State.SEALED, 0, 1, 2, length, 4,
                        3, 9, bounds.get(0), bounds.get(1));
                assertThrows(IOException.class, () -> view.loadThrough(falseSeal));
                assertFalse(view.loadedThrough(falseSeal));
            }
        }
        try (var view = view()) {
            var wrongTime = new Layout.Segment(id, "writer", Layout.State.SEALED, 0, 1, 2, length, 4, 3, 10, null, null);
            assertThrows(IOException.class, () -> view.loadThrough(wrongTime));
            view.loadThrough(new Layout.Segment(id, "writer", Layout.State.SEALED, 0, 1, 2, length, 4, 3, 9, null, null));
        }
    }

    @Test public void sealedSegmentsEndAtTheirFinalLengthOrFail() throws Exception {
        long sealed;
        try (var writer = writer()) {
            append(writer, "01", 1, "aa");
            append(writer, "02", 2, "bb");
            sealed = writer.durable();
        }
        write(record("03", 3, "cc")); // Bytes of an interrupted later write stay outside the final length.
        var view = view();
        view.loadThrough(sealed);
        assertEquals("bb", newest(view, "02", 9).value());
        assertNull(newest(view, "03", 9));
        view.close();

        var shorter = view();
        assertThrows(IOException.class, () -> shorter.loadThrough(sealed + 100));
        shorter.close();

        // A view that decoded past the final length as active drops what the seal excludes.
        var extended = view();
        refresh(extended);
        assertEquals("cc", newest(extended, "03", 9).value());
        extended.loadThrough(sealed);
        assertNull(newest(extended, "03", 9));
        assertEquals("bb", newest(extended, "02", 9).value());
        extended.close();

        // A final length that splits a record is corrupt.
        var split = view();
        assertThrows(IOException.class, () -> split.loadThrough(sealed - 1));
        split.close();
    }

    @Test public void sealedCorruptionIsReportedRegardlessOfSuccessors() throws Exception {
        long sealed;
        try (var writer = writer()) {
            append(writer, "01", 1, "aa");
            sealed = writer.durable();
        }
        try (var channel = FileChannel.open(SegmentWriter.path(directory, id), WRITE)) {
            channel.write(ByteBuffer.wrap(new byte[]{0x7f}), SegmentFormat.HEADER_BYTES + 6);
            channel.force(true);
        }
        var view = view();
        assertThrows(IOException.class, () -> view.loadThrough(sealed));
        view.close();
    }

    @Test public void conflictingCopiesOfOneVersionAreReported() throws Exception {
        try (var writer = writer()) {
            append(writer, "01", 1, "aa");
            append(writer, "01", 1, "aa"); // A replayed request repeats the same version.
            var view = view();
            refresh(view);
            assertEquals("aa", newest(view, "01", 1).value());
            view.close();
            append(writer, "01", 1, "bb");
            var second = view();
            assertThrows(SegmentView.Conflict.class, () -> refresh(second));
            second.close();
        }
    }

    @Test public void sealedStatisticsCoverExactlyTheForcedRecords() throws Exception {
        var writer = writer();
        assertEquals(LayoutEvent.Sealed.empty(id), writer.sealed());
        append(writer, "05", 4, "aa", "07", 2, null);
        append(writer, "0300", 9, "bb", "05", 3, "cc");
        // Every row copy counts, tombstones included; keys and timestamps span all of them.
        var sealed = writer.sealed();
        assertEquals(new LayoutEvent.Sealed(id, writer.durable(), 4, 2, 9, "0300", "07"), sealed);
        writer.close();
        // A failed append leaves the final length and every statistic at the last forced record.
        assertThrows(IOException.class, () -> append(writer, "00", 1, "cc", "ff", 20, "dd"));
        assertEquals(sealed, writer.sealed());
    }

    @Test public void keysTooLongForMetadataLeaveTheirBoundOpen() throws Exception {
        String longest = "ab".repeat(Layout.MAX_BOUND_CHARS / 2), longer = longest + "ab";
        assertEquals(longest, Layout.bound(longest));
        try (var writer = writer()) {
            append(writer, "01", 1, "aa", longer, 1, "bb");
            // A bound is omitted, never shortened: a prefix of the upper key would exclude that key itself.
            assertEquals("01", writer.sealed().lower());
            assertNull(writer.sealed().upper());
            append(writer, "00" + longer, 2, "cc");
            assertNull(writer.sealed().lower());
            assertNull(writer.sealed().upper());
        }
    }

    @Test public void failedWritersRefuseFurtherAppends() throws Exception {
        var writer = writer();
        append(writer, "01", 1, "aa");
        long durable = writer.durable();
        writer.close();
        assertThrows(IOException.class, () -> append(writer, "02", 2, "bb"));
        assertEquals(durable, writer.durable());
        assertThrows(IOException.class, () -> append(writer, "02", 2, "bb"));
        assertEquals("a failed append leaves the file at its durable end", durable, Files.size(SegmentWriter.path(directory, id)));
    }

    @Test public void coalescedRefreshesStartAfterTheyWereRequested() throws Exception {
        try (var writer = writer()) {
            append(writer, "01", 1, "aa");
            var view = view();
            var first = view.refresh();
            append(writer, "02", 2, "bb");
            // Whatever the first refresh read, a refresh requested after the append must see it.
            refresh(view);
            Futures.join(first);
            assertEquals("bb", newest(view, "02", 9).value());
            view.close();
        }
    }
}
