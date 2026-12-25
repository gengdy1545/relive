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
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorCompletionService;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;

import static java.nio.file.StandardOpenOption.READ;

/** Data plane only. No access to layout publication, leases, or the metadata store. */
final class MaintenanceWorker {
    /** Shared bounded upload executor and disk-slot semaphore across local parallel range workers. */
    record SharedUpload(ExecutorService executor, Semaphore slots, Set<Path> tempFiles) {}

    private final ReliveClientConfig.Maintenance limits;
    private final ObjectStore objects;
    private final Path directory, temporary;
    private final long deadline;
    private final MaintenanceDispatch.Work work;
    private final boolean journal;
    private final SharedUpload sharedUpload;
    private final Map<UUID, Long> l0RowsRead;

    MaintenanceWorker(MaintenanceDispatch.Work work, Path root, Path temporary, ObjectStore objects,
                      long deadline, boolean journal) {
        this(work, root, temporary, objects, deadline, journal, null, null);
    }

    MaintenanceWorker(MaintenanceDispatch.Work work, Path root, Path temporary, ObjectStore objects,
                      long deadline, boolean journal, SharedUpload sharedUpload, Map<UUID, Long> l0RowsRead) {
        this.work = work;
        this.directory = root.resolve(work.storage().toString());
        this.temporary = temporary;
        this.limits = work.limits();
        this.objects = objects;
        this.deadline = deadline;
        this.journal = journal;
        this.sharedUpload = sharedUpload;
        this.l0RowsRead = l0RowsRead;
    }

    MaintenanceDispatch.Result execute() throws IOException {
        checkTime();
        if (!Files.isDirectory(directory)) throw new IOException("Storage directory unavailable");
        return work.flush() ? flush() : lower();
    }

    private void checkTime() throws IOException {
        if (Thread.currentThread().isInterrupted() || deadline - System.nanoTime() <= 0)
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
                    if (deadline - System.nanoTime() < 0) throw new IOException("Maintenance round time limit reached");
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
            if (deadline - System.nanoTime() < 0) throw new IOException("Maintenance round time limit reached");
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
            int diskSlots = pipelinedDiskSlots(limits);
            if (!objects.supportsAsyncPut() || !merged.hasMore() || (sharedUpload == null && diskSlots <= 1)) {
                long emitted = 0, writing = 0, uploading = 0;
                while (merged.hasMore()) {
                    var id = allocate();
                    var local = Files.createTempFile(temporary, "relive-l1-", ".sst");
                    SortedRun.Written written;
                    try {
                        Files.delete(local);
                        long began = System.nanoTime();
                        var counted = new Counting(merged.chunk(limits.sstBytes()));
                        written = SortedRun.writeScratchFile(local, counted, Math.max(1, Math.min(estimate, totalRows - emitted)));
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
            }
            return lowerPipelined(storageId, merged, totalRows, estimate, outputs, diskSlots);
        } finally {
            SortedRun.closeAll(opened);
        }
    }

    /**
     * Bounds simultaneous temporary L1 SSTs on disk (in-progress local write + in-flight uploads) to fit comfortably
     * within a 512 MiB AWS Lambda /tmp budget (<= 3 SSTs at 64 MiB; falls back to sequential 1 SST at >= 128 MiB).
     */
    static int pipelinedDiskSlots(ReliveClientConfig.Maintenance limits) {
        int byDisk = (int) Math.min(4L, (224L << 20) / Math.max(1L, limits.sstBytes()));
        return Math.max(1, Math.min(Math.min(4, Math.max(1, limits.flushConcurrency())), byDisk));
    }

    /**
     * Overlaps object uploads with local merge/write on a bounded worker pool so S3 PUT+HEAD latency stays off the
     * merge critical path while strictly capping simultaneous temporary SSTs to {@code diskSlots}.
     */
    private MaintenanceDispatch.Result lowerPipelined(UUID storageId, Merged merged, long totalRows, long estimate,
                                                      List<Layout.Run> outputs, int diskSlots) throws IOException {
        boolean ownsUploader = sharedUpload == null;
        ExecutorService uploader = ownsUploader ? Executors.newFixedThreadPool(diskSlots, runnable -> {
            var thread = new Thread(runnable, "relive-lower-upload");
            thread.setDaemon(true);
            return thread;
        }) : sharedUpload.executor();
        var completion = new ExecutorCompletionService<Void>(uploader);
        var uploadSlots = ownsUploader ? new Semaphore(diskSlots) : sharedUpload.slots();
        var uploadFailed = new AtomicReference<Throwable>();
        var uploadNanos = new LongAdder();
        Set<Path> ownedTempFiles = ConcurrentHashMap.newKeySet();
        Set<Path> trackedTempFiles = ownsUploader ? ownedTempFiles : sharedUpload.tempFiles();
        var ownFutures = new ArrayList<Future<Void>>();
        int submitted = 0;
        long emitted = 0, writing = 0, uploadWait = 0;
        boolean completed = false;
        try {
            while (merged.hasMore()) {
                rethrowIfFailed(uploadFailed);
                long waitStart = System.nanoTime();
                long waitNanos = deadline - waitStart;
                if (waitNanos <= 0) {
                    rethrowIfFailed(uploadFailed);
                    throw new IOException("Maintenance worker deadline reached");
                }
                boolean acquired = false;
                boolean handedOff = false;
                Path local = null;
                try {
                    try {
                        if (!uploadSlots.tryAcquire(waitNanos, TimeUnit.NANOSECONDS)) {
                            rethrowIfFailed(uploadFailed);
                            throw new IOException("Maintenance worker deadline reached");
                        }
                        acquired = true;
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        throw new IOException("Interrupted while waiting for upload slot", interrupted);
                    }
                    uploadWait += System.nanoTime() - waitStart;
                    rethrowIfFailed(uploadFailed);
                    var id = allocate();
                    local = Files.createTempFile(temporary, "relive-l1-", ".sst");
                    Files.delete(local);
                    long began = System.nanoTime();
                    var counted = new Counting(merged.chunk(limits.sstBytes()));
                    var written = SortedRun.writeScratchFile(local, counted, Math.max(1, Math.min(estimate, totalRows - emitted)));
                    writing += System.nanoTime() - began;
                    emitted += counted.rows;
                    outputs.add(run(id, 1, written, counted.rows));
                    var uploadFile = local;
                    var objectName = ReliveClient.objectName(storageId, id);
                    ownedTempFiles.add(uploadFile);
                    if (!ownsUploader) trackedTempFiles.add(uploadFile);
                    var future = completion.submit(() -> {
                        long uploadStart = System.nanoTime();
                        try {
                            if (uploadFailed.get() != null) return null;
                            checkTime();
                            objects.put(objectName, uploadFile);
                            uploadNanos.add(System.nanoTime() - uploadStart);
                            return null;
                        } catch (Throwable error) {
                            uploadFailed.compareAndSet(null, error);
                            if (error instanceof IOException io) throw io;
                            if (error instanceof Error e) throw e;
                            if (error instanceof RuntimeException r) throw r;
                            throw new IOException("Failed to upload object " + objectName, error);
                        } finally {
                            try { Files.deleteIfExists(uploadFile); }
                            catch (IOException ignored) { /* best-effort temp cleanup */ }
                            ownedTempFiles.remove(uploadFile);
                            if (!ownsUploader) trackedTempFiles.remove(uploadFile);
                            uploadSlots.release();
                        }
                    });
                    ownFutures.add(future);
                    handedOff = true;
                    submitted++;
                } finally {
                    if (!handedOff) {
                        if (local != null) {
                            ownedTempFiles.remove(local);
                            if (!ownsUploader) trackedTempFiles.remove(local);
                            try { Files.deleteIfExists(local); }
                            catch (IOException ignored) { /* best-effort temp cleanup */ }
                        }
                        if (acquired) uploadSlots.release();
                    }
                }
                checkTime();
            }
            long drainStart = System.nanoTime();
            for (int i = 0; i < submitted; i++) {
                long remaining = deadline - System.nanoTime();
                if (remaining <= 0) {
                    rethrowIfFailed(uploadFailed);
                    var immediate = completion.poll();
                    if (immediate == null) throw new IOException("Maintenance worker deadline reached");
                    joinUpload(immediate);
                    continue;
                }
                Future<Void> done;
                try {
                    done = completion.poll(remaining, TimeUnit.NANOSECONDS);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IOException("Interrupted while uploading outputs", interrupted);
                }
                if (done == null) {
                    rethrowIfFailed(uploadFailed);
                    throw new IOException("Maintenance worker deadline reached");
                }
                joinUpload(done);
            }
            uploadWait += System.nanoTime() - drainStart;
            rethrowIfFailed(uploadFailed);
            checkTime();
            completed = true;
            var phases = new LinkedHashMap<String, Long>();
            phases.put("merge_write", millis(writing));
            phases.put("upload", millis(uploadNanos.sum()));
            phases.put("upload_wait", millis(uploadWait));
            return work.result(outputs, phases);
        } finally {
            if (!completed) {
                uploadFailed.compareAndSet(null, new IOException("Maintenance lower aborted"));
                for (var f : ownFutures) f.cancel(true);
            }
            if (ownsUploader) {
                uploader.shutdownNow();
                boolean interrupted = Thread.interrupted();
                try {
                    uploader.awaitTermination(5, TimeUnit.SECONDS);
                } catch (InterruptedException ignored) {
                    interrupted = true;
                } finally {
                    if (interrupted) Thread.currentThread().interrupt();
                }
                for (var leftover : List.copyOf(ownedTempFiles)) {
                    try { Files.deleteIfExists(leftover); }
                    catch (IOException ignored) { /* best-effort temp cleanup */ }
                }
            }
        }
    }

    private static void joinUpload(Future<Void> upload) throws IOException {
        try {
            upload.get();
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted while uploading outputs", interrupted);
        } catch (ExecutionException failure) {
            throw Futures.unwrap(failure);
        }
    }

    private static void rethrowIfFailed(AtomicReference<Throwable> failure) throws IOException {
        var error = failure.get();
        if (error == null) return;
        if (error instanceof IOException io) throw io;
        if (error instanceof Error e) throw e;
        if (error instanceof RuntimeException r) throw r;
        throw new IOException("Maintenance upload failed", error);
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
                    if (ref.level() == 0 && l0RowsRead != null) l0RowsRead.put(ref.id(), count);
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
        private static final int WINDOW = 8 << 20;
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
