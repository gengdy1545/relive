package org.relive;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;

import static java.nio.file.StandardOpenOption.READ;

/** Data plane only. No access to layout publication, leases, or the metadata store. */
final class MaintenanceWorker {
    private final ReliveClientConfig.Maintenance limits;
    private final ObjectStore objects;
    private final Path directory, temporary;
    private final long deadline;
    private final MaintenanceDispatch.Work work;
    private final boolean journal;

    MaintenanceWorker(MaintenanceDispatch.Work work, Path root, Path temporary, ObjectStore objects,
                      long deadline, boolean journal) {
        this.work = work;
        this.directory = root.resolve(work.storage().toString());
        this.temporary = temporary;
        this.limits = work.limits();
        this.objects = objects;
        this.deadline = deadline;
        this.journal = journal;
    }

    MaintenanceDispatch.Result execute() throws IOException {
        checkTime();
        if (!Files.isDirectory(directory)) throw new IOException("Storage directory unavailable");
        return work.flush() ? flush() : lower();
    }

    private void checkTime() throws IOException {
        if (Thread.currentThread().isInterrupted() || System.nanoTime() >= deadline)
            throw new IOException("Maintenance worker deadline reached");
    }

    private UUID allocate() throws IOException {
        checkTime();
        var id = UUID.randomUUID();
        if (journal) MaintenanceGc.register(directory, work, id);
        return id;
    }

    /** Durations summed over a flush's reading threads. */
    private static final class Phases {
        final LongAdder open = new LongAdder(), read = new LongAdder(), decode = new LongAdder(), sort = new LongAdder();
    }

    private MaintenanceDispatch.Result flush() throws IOException {
        var m = limits;
        var inputs = work.segments();
        long started = System.nanoTime();
        long inputBytes = inputs.stream().mapToLong(Layout.Segment::length).sum();
        long inputRows = inputs.stream().mapToLong(Layout.Segment::rows).sum();
        var phases = new Phases();
        var sorted = readAll(directory, inputs, phases);
        long read = System.nanoTime();
        // Parallel writing must not split the output into more SSTs than its size calls for.
        int parts = (int) Math.min(m.flushConcurrency(), Math.max(1, (inputBytes + m.sstBytes() - 1) / m.sstBytes()));
        var outputs = writeAll(directory, partition(sorted, parts), Math.max(1, m.sstBytes()
                / Math.max(32, inputBytes / Math.max(1, inputRows))));
        if (!outputs.isEmpty()) try (var parent = FileChannel.open(directory, READ)) { parent.force(true); }
        long wrote = System.nanoTime();
        var spent = new LinkedHashMap<String, Long>();
        spent.put("concurrency", (long) m.flushConcurrency());
        spent.put("partitions", (long) parts);
        spent.put("open", millis(phases.open.sum()));
        spent.put("read", millis(phases.read.sum()));
        spent.put("decode", millis(phases.decode.sum()));
        spent.put("sort", millis(phases.sort.sum()));
        spent.put("read_wall", millis(read - started));
        spent.put("merge_write", millis(wrote - read));
        return work.result(outputs, spent);
    }

    /**
     * Reads, checks, decodes and sorts each input on its own thread: at most flush_concurrency files are open
     * and at most flush_read_bytes of undecoded input is held at once. No read starts after the round's deadline.
     */
    private List<List<SortedRun.Row>> readAll(Path directory, List<Layout.Segment> inputs, Phases phases) throws IOException {
        var m = limits;
        var pool = flushThreads(inputs.size());
        var budget = new Semaphore((int) m.flushReadBytes());
        try {
            var reads = new ArrayList<Future<List<SortedRun.Row>>>();
            for (var segment : inputs) reads.add(pool.submit(() -> {
                int permits = (int) Math.min(segment.length(), m.flushReadBytes());
                budget.acquire(permits);
                try {
                    if (System.nanoTime() > deadline) throw new IOException("Maintenance round time limit reached");
                    return read(directory, segment, phases);
                } finally {
                    budget.release(permits);
                }
            }));
            var sorted = new ArrayList<List<SortedRun.Row>>();
            for (var read : reads) sorted.add(join(read));
            return sorted;
        } finally {
            pool.shutdownNow();
        }
    }

    private java.util.concurrent.ExecutorService flushThreads(int tasks) {
        return Executors.newFixedThreadPool(Math.min(limits.flushConcurrency(), Math.max(1, tasks)), work -> {
            var thread = new Thread(work, "relive-flush");
            thread.setDaemon(true);
            return thread;
        });
    }

    /**
     * Cuts sorted inputs at shared keys into at most {@code parts} ranges of similar row counts, so the versions of
     * one key stay in one range and the ranges can be merged and written independently.
     */
    private static List<List<List<SortedRun.Row>>> partition(List<List<SortedRun.Row>> sorted, int parts) {
        long total = sorted.stream().mapToLong(List::size).sum();
        if (parts <= 1 || total == 0) return List.of(sorted);
        long step = Math.max(1, total / (64L * parts));
        var samples = new ArrayList<String>();
        for (var rows : sorted) for (long i = Math.min(step / 2, rows.size() - 1L); i >= 0 && i < rows.size(); i += step)
            samples.add(rows.get((int) i).key());
        if (samples.isEmpty()) return List.of(sorted);
        samples.sort(null);
        var cuts = new ArrayList<String>();
        for (int i = 1; i < parts; i++) {
            String key = samples.get((int) ((long) i * samples.size() / parts));
            if (cuts.isEmpty() || cuts.get(cuts.size() - 1).compareTo(key) < 0) cuts.add(key);
        }
        var partitions = new ArrayList<List<List<SortedRun.Row>>>();
        var starts = new int[sorted.size()];
        for (int p = 0; p <= cuts.size(); p++) {
            var partition = new ArrayList<List<SortedRun.Row>>();
            for (int i = 0; i < sorted.size(); i++) {
                var rows = sorted.get(i);
                int end = p == cuts.size() ? rows.size() : firstAtOrAfter(rows, cuts.get(p));
                if (end > starts[i]) partition.add(rows.subList(starts[i], end));
                starts[i] = end;
            }
            partitions.add(partition);
        }
        return partitions;
    }

    /** The index of the first row whose key is at or after {@code key}. */
    private static int firstAtOrAfter(List<SortedRun.Row> rows, String key) {
        int low = 0, high = rows.size();
        while (low < high) {
            int mid = (low + high) >>> 1;
            if (rows.get(mid).key().compareTo(key) < 0) low = mid + 1;
            else high = mid;
        }
        return low;
    }

    /** Merges and writes each key range on its own thread; the outputs are in key order. */
    private List<Layout.Run> writeAll(Path directory, List<List<List<SortedRun.Row>>> partitions, long rowsPerOutput)
            throws IOException {
        var pool = flushThreads(partitions.size());
        try {
            var writes = new ArrayList<Future<List<Layout.Run>>>();
            for (var partition : partitions) writes.add(pool.submit(() -> write(directory, partition, rowsPerOutput)));
            var outputs = new ArrayList<Layout.Run>();
            for (var write : writes) outputs.addAll(join(write));
            return outputs;
        } finally {
            pool.shutdownNow();
        }
    }

    /** Merges one key range, collapsing repeated versions, into SSTs of about sst_bytes each. */
    private List<Layout.Run> write(Path directory, List<List<SortedRun.Row>> inputs, long rowsPerOutput) throws IOException {
        var sources = new ArrayList<SortedRun.Rows>();
        long rows = 0;
        for (var input : inputs) {
            var iterator = input.iterator();
            sources.add(() -> iterator.hasNext() ? iterator.next() : null);
            rows += input.size();
        }
        var merged = new Merged(SortedRun.merge(sources, false));
        var outputs = new ArrayList<Layout.Run>();
        long emitted = 0;
        while (merged.hasMore()) {
            if (System.nanoTime() > deadline) throw new IOException("Maintenance round time limit reached");
            var id = allocate();
            var counted = new Counting(merged.chunk(limits.sstBytes()));
            var written = SortedRun.writeFile(directory.resolve(id + ".sst"), counted, Math.max(1, Math.min(rowsPerOutput, rows - emitted)));
            emitted += counted.rows;
            outputs.add(run(id, 0, written, counted.rows));
        }
        return outputs;
    }

    private static <T> T join(Future<T> future) throws IOException {
        try {
            return future.get();
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted while flushing", interrupted);
        } catch (ExecutionException failure) {
            throw Futures.unwrap(failure);
        }
    }

    /** A sealed segment's rows in order, read uncached; unlike a live reader, every record within its final length must be valid. */
    private static List<SortedRun.Row> read(Path directory, Layout.Segment segment, Phases phases) throws IOException {
        if (segment.empty()) return List.of();
        var path = SegmentWriter.path(directory, segment.id());
        if (segment.length() > SegmentFormat.MAX_SEGMENT_BYTES) throw new IOException("Segment exceeds the maintenance memory limit: " + path);
        long started = System.nanoTime(), opened, read;
        byte[] bytes;
        try (var reader = new DirectReader(path, new CfsIo())) {
            opened = System.nanoTime();
            bytes = reader.readRange(0, segment.length());
            read = System.nanoTime();
        }
        long closed = System.nanoTime();
        phases.open.add(opened - started + closed - read);
        phases.read.add(read - opened);
        if (bytes.length < segment.length()) throw new IOException("Sealed segment is shorter than its final length: " + path);
        if (!SegmentFormat.isHeader(bytes)) throw new IOException("Invalid segment header: " + path);
        var rows = new ArrayList<SortedRun.Row>((int) Math.min(segment.rows(), bytes.length / 16));
        int position = SegmentFormat.HEADER_BYTES;
        long minTs = Long.MAX_VALUE, maxTs = Long.MIN_VALUE;
        while (position < bytes.length) {
            var parsed = SegmentFormat.parse(bytes, position);
            if (parsed.status() != SegmentFormat.Status.COMPLETE || parsed.next() > bytes.length)
                throw new IOException("Corrupt segment record at offset " + position + " of " + path);
            for (var row : parsed.rows()) {
                minTs = Math.min(minTs, row.ts());
                maxTs = Math.max(maxTs, row.ts());
            }
            rows.addAll(parsed.rows());
            position = parsed.next();
        }
        if (rows.size() != segment.rows()) throw new IOException("Segment row count differs from its seal: " + path);
        long sorting = System.nanoTime();
        phases.decode.add(sorting - closed);
        rows.sort(null);
        phases.sort.add(System.nanoTime() - sorting);
        // Readers exclude the segment by these statistics, so ones that disagree with its records are reported.
        if (minTs != segment.minTs() || maxTs != segment.maxTs()
                || segment.lower() != null && !rows.get(0).key().equals(segment.lower())
                || segment.upper() != null && !rows.get(rows.size() - 1).key().equals(segment.upper()))
            throw new IOException("Segment statistics differ from its seal: " + path);
        return rows;
    }

    private static long millis(long nanos) { return TimeUnit.NANOSECONDS.toMillis(nanos); }

    private Layout.Run run(UUID id, int level, SortedRun.Written written, long rows) {
        return new Layout.Run(id, level, written.bytes(), rows, written.bounds().lower(), written.bounds().upper(),
                written.minTs(), written.maxTs(),
                work.version() == 2 && SortedRun.usableTail(written.tailBytes(), written.bytes()) ? written.tailBytes() : 0);
    }

    private MaintenanceDispatch.Result lower() throws IOException {
        var storageId = work.storage();
        var all = work.runs();
        long inputBytes = all.stream().mapToLong(Layout.Run::bytes).sum();
        var opened = new ArrayList<SortedRun>();
        try (var level1 = new LevelOne(all)) {
            var sources = new ArrayList<SortedRun.Rows>();
            for (var run : all) {
                if (run.level() != 0) continue;
                checkTime();
                var file = open(directory, storageId, run);
                opened.add(file);
                sources.add(checkedRows(file, run));
            }
            sources.add(level1);
            var merged = new Merged(SortedRun.merge(sources, false));
            long totalRows = all.stream().mapToLong(Layout.Run::rows).sum();
            long rowBytes = Math.max(32, inputBytes / Math.max(1, totalRows));
            long estimate = Math.max(1, limits.sstBytes() / rowBytes);
            var outputs = new ArrayList<Layout.Run>();
            long emitted = 0, writing = 0, uploading = 0;
            while (merged.hasMore()) {
                var id = allocate();
                var local = Files.createTempFile(temporary, "relive-l1-", ".sst");
                SortedRun.Written written;
                try {
                    Files.delete(local);
                    long began = System.nanoTime();
                    var counted = new Counting(merged.chunk(limits.sstBytes()));
                    written = SortedRun.writeFile(local, counted, Math.max(1, Math.min(estimate, totalRows - emitted)));
                    long localWritten = System.nanoTime();
                    objects.put(ReliveClient.objectName(storageId, id), local);
                    writing += localWritten - began;
                    uploading += System.nanoTime() - localWritten;
                    emitted += counted.rows;
                    outputs.add(run(id, 1, written, counted.rows));
                } finally {
                    Files.deleteIfExists(local);
                }
                checkTime();
            }
            return work.result(outputs, Map.of("merge_write", millis(writing), "upload", millis(uploading)));
        } finally {
            SortedRun.closeAll(opened);
        }
    }

    private SortedRun open(Path directory, UUID storageId, Layout.Run run) throws IOException {
        var input = run.level() == 0 ? new SortedRun.FileInput(directory.resolve(run.id() + ".sst"), run.bytes(), new CfsIo())
                : new ReadAhead(objects.open(ReliveClient.objectName(storageId, run.id()), run.bytes()));
        return SortedRun.forMerge(input);
    }

    /** Check before seeking. The range containing the advertised last key must
     * read through EOF, or an understated upper bound could hide a suffix. */
    private SortedRun.Rows checkedRows(SortedRun file, Layout.Run ref) throws IOException {
        file.verifyDirectory(ref);
        boolean first = work.lower() == null || work.lower().compareTo(ref.lower()) <= 0;
        boolean last = (work.lower() == null || work.lower().compareTo(ref.upper()) <= 0)
                && (work.upper() == null || work.upper().compareTo(ref.upper()) > 0);
        var rows = file.rows(first ? null : work.lower(), true, last ? null : work.upper(), false, false);
        return new SortedRun.Rows() {
            private long count;
            private String end;

            @Override public SortedRun.Row next() throws IOException {
                var row = rows.next();
                if (row == null) {
                    if (last && (!ref.upper().equals(end) || first && count != ref.rows()))
                        throw new IOException("SST end differs from its layout: " + ref.id());
                } else {
                    if (row.key().compareTo(ref.lower()) < 0 || row.key().compareTo(ref.upper()) > 0)
                        throw new IOException("Row outside SST bounds: " + ref.id());
                    end = row.key();
                    count++;
                }
                return row;
            }
        };
    }

    /** L1 files in one layout are disjoint. Feed the merge one ordered cursor
     * so only one object's directory and read-ahead window stay live per worker. */
    private final class LevelOne implements SortedRun.Rows, AutoCloseable {
        private final List<Layout.Run> files;
        private int next;
        private SortedRun current;
        private SortedRun.Rows rows;

        LevelOne(List<Layout.Run> all) throws IOException {
            files = all.stream().filter(run -> run.level() == 1)
                    .sorted(Comparator.comparing(Layout.Run::lower)).toList();
            for (int i = 1; i < files.size(); i++)
                if (files.get(i - 1).overlaps(files.get(i))) throw new IOException("Overlapping level-1 inputs");
        }

        @Override public SortedRun.Row next() throws IOException {
            while (true) {
                if (current == null) {
                    if (next == files.size()) return null;
                    checkTime();
                    var file = files.get(next++);
                    current = open(directory, work.storage(), file);
                    rows = checkedRows(current, file);
                }
                var row = rows.next();
                if (row == null) {
                    close();
                    continue;
                }
                return row;
            }
        }

        @Override public void close() throws IOException {
            var done = current;
            current = null;
            rows = null;
            if (done != null) done.close();
        }
    }

    /** A merged stream cut into chunks at key boundaries. */
    private static final class Merged {
        private final SortedRun.Rows source;
        private SortedRun.Row pending;
        private SortedRun.Row previous;

        Merged(SortedRun.Rows source) throws IOException {
            this.source = source;
            pending = source.next();
        }

        boolean hasMore() { return pending != null; }

        /** Versions identical across inputs collapse; differing copies fail the task. */
        SortedRun.Rows chunk(long targetBytes) {
            return new SortedRun.Rows() {
                private long bytes;
                private boolean first = true;

                @Override public SortedRun.Row next() throws IOException {
                    while (pending != null) {
                        var row = pending;
                        if (previous != null && previous.compareTo(row) == 0) {
                            if (!java.util.Objects.equals(previous.value(), row.value()))
                                throw new IOException("Conflicting values of version " + row.key() + "@" + row.ts());
                            pending = source.next();
                            continue;
                        }
                        if (!first && bytes > targetBytes && !row.key().equals(previous.key())) return null;
                        pending = source.next();
                        first = false;
                        bytes += RowCodec.size(row);
                        previous = row;
                        return row;
                    }
                    return null;
                }
            };
        }
    }

    private static final class Counting implements SortedRun.Rows {
        private final SortedRun.Rows source;
        private long rows;

        Counting(SortedRun.Rows source) { this.source = source; }

        @Override public SortedRun.Row next() throws IOException {
            var row = source.next();
            if (row != null) rows++;
            return row;
        }
    }

    /** Sequential block reads of an object come from one wider range read. */
    private static final class ReadAhead implements SortedRun.Input {
        private static final int WINDOW = 4 << 20;
        private final SortedRun.Input source;
        private byte[] window;
        private long start = -1;

        ReadAhead(SortedRun.Input source) { this.source = source; }

        @Override public long size() throws IOException { return source.size(); }

        @Override public ByteBuffer read(int length, long offset) throws IOException {
            if (window == null || offset < start || offset + length > start + window.length) {
                int wanted = (int) Math.min(Math.max(WINDOW, length), size() - offset);
                var data = source.read(wanted, offset);
                window = new byte[data.remaining()];
                data.get(window);
                start = offset;
            }
            return ByteBuffer.wrap(java.util.Arrays.copyOfRange(window, (int) (offset - start), (int) (offset - start) + length));
        }

        @Override public void close() throws IOException { source.close(); }
    }

}
