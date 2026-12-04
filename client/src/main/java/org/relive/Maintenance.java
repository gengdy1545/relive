package org.relive;

import org.relive.MetaStore.Lease;
import org.relive.MetaStore.Shard;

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
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.LongAdder;

import static java.nio.file.StandardOpenOption.READ;

/**
 * One bounded maintenance round over an index: sealed segments become level-0 SSTs, level-0 SSTs become
 * nonoverlapping level-1 SSTs in object storage, and long event logs get a checkpoint. Work is serialized
 * per shard by a lease, and every publication is conditional on that lease and on its inputs still being current.
 * It is independent of how the process is started.
 */
public final class Maintenance {
    /**
     * Reclaims nothing: replaced and unreferenced files stay for readers. {@code plan} reports which of them a
     * collector could delete and why, recording retirements that publishers left out; it deletes nothing.
     */
    public record Options(List<String> shards, Path temporary, boolean flush, boolean lower, boolean checkpoint, boolean plan) {
        public Options { shards = List.copyOf(shards); }
        public Options(List<String> shards, Path temporary, boolean flush, boolean lower, boolean checkpoint) {
            this(shards, temporary, flush, lower, checkpoint, false);
        }
        public static Options all(Path temporary) { return new Options(List.of(), temporary, true, true, true, false); }
    }

    /** {@code phases} are milliseconds; a flush's open, read, decode and sort are summed over its reading threads. */
    public record Task(String kind, String outcome, int inputs, long inputBytes, int outputs, long outputBytes,
                       long outputRows, long millis, Map<String, Long> phases) {}
    public record Segments(int ready, int active, int sealed, long sealedBytes, long oldestSealedMillis) {}
    public record Levels(int runs, long bytes) {}
    /** A READY segment never activated, or an ACTIVE one never sealed, for longer than stale_segment_ms. */
    public record Stale(String segment, String owner, String state, long ageMillis) {}
    public record ShardReport(String shard, boolean leased, long generation, Segments segments, Levels level0, Levels level1,
                              List<Task> tasks, List<Stale> staleSegments, String failure, Collection collection) {
        public ShardReport(String shard, boolean leased, long generation, Segments segments, Levels level0, Levels level1,
                           List<Task> tasks, List<Stale> staleSegments, String failure) {
            this(shard, leased, generation, segments, level0, level1, tasks, staleSegments, failure, null);
        }
    }

    /** One file of a collection plan and why it may or may not be deleted. */
    public record Candidate(String file, long generation, long ageMillis, String reason) {}

    /**
     * What a collector could reclaim at layout {@code generation}, on this planner's clock. A retired file may be
     * deleted once {@code now - confirmedAt >= graceMillis}, where the grace exceeds A + Q + ε (layout age, query
     * deadline and clock skew between the recording publisher and the planner). Files of the storage directory that
     * neither the layout nor a retirement names are orphans, or in progress while younger than {@code youngMillis}.
     * Metadata counts say what the log keeps; this round deletes nothing.
     */
    public record Collection(long generation, long now, long graceMillis, long youngMillis, int retirements, int backfilled,
                             int eligible, int protectedByGrace, int referenced, int absent, int unchecked, long eligibleBytes,
                             int orphans, long orphanBytes, int inProgress, Map<String, Long> metadata, List<Candidate> files,
                             String note) {}

    private final ReliveClientConfig config;
    private final MetaStore metadata;
    private final ObjectStore objects;
    private final Options options;
    private final long deadline;
    private final String owner = "maintainer-" + UUID.randomUUID();
    private final ScheduledExecutorService heartbeat = Executors.newSingleThreadScheduledExecutor(work -> {
        var thread = new Thread(work, "relive-lease");
        thread.setDaemon(true);
        return thread;
    });

    private Maintenance(ReliveClientConfig config, MetaStore metadata, ObjectStore objects, Options options) {
        this.config = config;
        this.metadata = metadata;
        this.objects = objects;
        this.options = options;
        this.deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(config.maintenance().maxRuntimeMillis());
    }

    /** Runs one round and returns one report per shard; a failed shard reports its first failure and the round continues. */
    public static List<ShardReport> runOnce(ReliveClientConfig config, Options options) throws IOException {
        try (var metadata = DynamoMetaStore.connect(config.metastore())) {
            var objects = config.objectStore() == null ? null : S3ObjectStore.connect(config.objectStore());
            try {
                return new Maintenance(config, metadata, objects, options).run();
            } finally {
                if (objects != null) objects.close();
            }
        }
    }

    /** As {@link #runOnce}, with injected metadata and object storage. */
    static List<ShardReport> runOnce(ReliveClientConfig config, Options options, MetaStore metadata, ObjectStore objects)
            throws IOException {
        return new Maintenance(config, metadata, objects, options).run();
    }

    private List<ShardReport> run() throws IOException {
        try {
            var catalog = metadata.catalog(config.index()).orElseThrow(() ->
                    new IOException("Missing index catalog: " + config.index()));
            var wanted = options.shards().isEmpty() ? catalog.shards() : options.shards();
            var reports = new ArrayList<ShardReport>();
            for (var id : wanted) {
                if (!catalog.shards().contains(id)) throw new IOException("Unknown shard " + id);
                reports.add(shard(new Shard(config.index(), id), catalog.storageId()));
            }
            return reports;
        } finally {
            heartbeat.shutdownNow();
        }
    }

    private ShardReport shard(Shard shard, UUID storageId) {
        var layouts = new LayoutReader(metadata, shard, config.publicationAttempts(), IoExecutor.POOL, new ClientMetrics());
        var tasks = new ArrayList<Task>();
        Layout layout;
        Collection collection = null;
        try {
            var lease = metadata.acquire(shard, owner, config.maintenance().leaseMillis());
            if (lease.isEmpty()) return report(shard, false, layouts.fresh(), tasks, null);
            try (var held = new HeldLease(lease.get())) {
                boolean progress = true;
                while (progress && System.nanoTime() < deadline) {
                    layout = layouts.fresh();
                    if (options.flush() && shouldFlush(layout)) tasks.add(flush(layouts, shard, storageId, held, layout));
                    else if (options.lower() && objects != null && shouldLower(layout)) tasks.add(lower(layouts, shard, storageId, held, layout));
                    else progress = false;
                }
                if (options.checkpoint()) checkpoint(layouts, shard);
                if (options.plan()) collection = plan(layouts, shard, storageId);
            }
            var done = report(shard, true, layouts.fresh(), tasks, null);
            return collection == null ? done : withCollection(done, collection);
        } catch (IOException | RuntimeException error) {
            try { return report(shard, true, layouts.fresh(), tasks, String.valueOf(error.getMessage())); }
            catch (IOException layoutFailure) { return new ShardReport(shard.id(), true, -1, null, null, null, tasks, List.of(), String.valueOf(error)); }
        }
    }

    private ShardReport report(Shard shard, boolean leased, Layout layout, List<Task> tasks, String failure) {
        long now = System.currentTimeMillis(), oldest = 0, sealedBytes = 0;
        int ready = 0, active = 0, sealed = 0;
        var stale = new ArrayList<Stale>();
        for (var segment : layout.segments()) {
            long age = switch (segment.state()) {
                case READY -> { ready++; yield now - segment.readyAt(); }
                case ACTIVE -> { active++; yield now - segment.activatedAt(); }
                case SEALED -> {
                    sealed++;
                    sealedBytes += segment.length();
                    oldest = Math.max(oldest, now - segment.sealedAt());
                    yield -1;
                }
            };
            if (age >= config.maintenance().staleSegmentMillis())
                stale.add(new Stale(segment.id().toString(), segment.owner(), segment.state().name(), age));
        }
        return new ShardReport(shard.id(), leased, layout.generation(), new Segments(ready, active, sealed, sealedBytes, oldest),
                levels(layout.level0()), levels(layout.level1()), List.copyOf(tasks), List.copyOf(stale), failure);
    }

    private static Levels levels(List<Layout.Run> runs) {
        return new Levels(runs.size(), runs.stream().mapToLong(Layout.Run::bytes).sum());
    }

    /** A renewed lease; losing it stops the round's publications. */
    private final class HeldLease implements AutoCloseable {
        private final Lease lease;
        private final AtomicBoolean lost = new AtomicBoolean();
        private final java.util.concurrent.ScheduledFuture<?> renewal;

        HeldLease(Lease lease) {
            this.lease = lease;
            long period = Math.max(1, config.maintenance().leaseMillis() / 3);
            renewal = heartbeat.scheduleAtFixedRate(() -> {
                try { if (!metadata.renew(lease, config.maintenance().leaseMillis())) lost.set(true); }
                catch (IOException | RuntimeException unavailable) { /* the token check at publication decides */ }
            }, period, period, TimeUnit.MILLISECONDS);
        }

        void require() throws MetaStore.LeaseLost {
            if (lost.get()) throw new MetaStore.LeaseLost("Maintenance lease was superseded");
        }

        @Override public void close() throws IOException {
            renewal.cancel(false);
            if (!lost.get()) metadata.release(lease);
        }
    }

    // ---- Sealed segments to level 0 ----

    private boolean shouldFlush(Layout layout) {
        var sealed = sealed(layout);
        if (sealed.isEmpty()) return false;
        var m = config.maintenance();
        long bytes = sealed.stream().mapToLong(Layout.Segment::length).sum();
        long oldest = System.currentTimeMillis() - sealed.stream().mapToLong(Layout.Segment::sealedAt).min().orElseThrow();
        return sealed.size() >= m.flushMinSegments() || bytes >= m.flushMinBytes() || oldest >= m.flushMaxWaitMillis();
    }

    private static List<Layout.Segment> sealed(Layout layout) {
        return layout.segments().stream().filter(Layout.Segment::sealed)
                .sorted(Comparator.comparingLong(Layout.Segment::sealedAt)).toList();
    }

    /** Durations summed over a flush's reading threads. */
    private static final class Phases {
        final LongAdder open = new LongAdder(), read = new LongAdder(), decode = new LongAdder(), sort = new LongAdder();
    }

    /**
     * Turns a batch of sealed segments, fixed from one layout, into level-0 SSTs. Sealed segments never change, so
     * the batch is read concurrently without further layout reads; publication still requires the lease and every
     * input to be sealed in the layout current at that time, and keeps every concurrent change.
     */
    private Task flush(LayoutReader layouts, Shard shard, UUID storageId, HeldLease held, Layout layout) throws IOException {
        long started = System.nanoTime();
        var m = config.maintenance();
        var inputs = new ArrayList<Layout.Segment>();
        long inputBytes = 0, inputRows = 0;
        for (var segment : sealed(layout)) {
            if (!inputs.isEmpty() && inputBytes + segment.length() > m.flushMaxInputBytes()) break;
            inputs.add(segment);
            inputBytes += segment.length();
            inputRows += segment.rows();
        }
        var directory = config.cfsRoot().resolve(storageId.toString());
        var phases = new Phases();
        var sorted = readAll(directory, inputs, phases);
        long read = System.nanoTime();
        // Parallel writing must not split the output into more SSTs than its size calls for.
        int parts = (int) Math.min(m.flushConcurrency(), Math.max(1, (inputBytes + m.sstBytes() - 1) / m.sstBytes()));
        var outputs = writeAll(directory, partition(sorted, parts), Math.max(1, m.sstBytes()
                / Math.max(32, inputBytes / Math.max(1, inputRows))));
        if (!outputs.isEmpty()) try (var parent = FileChannel.open(directory, READ)) { parent.force(true); }
        long wrote = System.nanoTime();
        held.require();
        var ids = inputs.stream().map(Layout.Segment::id).toList();
        var event = new LayoutEvent.Flush(UUID.randomUUID(), UUID.randomUUID(), ids, outputs, System.currentTimeMillis());
        long generation = layouts.publish(event, held.lease, current -> {
            for (var id : ids) {
                var segment = current.segment(id);
                if (segment == null || !segment.sealed()) throw new IOException("Flush input is no longer sealed: " + id);
            }
            return true;
        });
        var spent = new LinkedHashMap<String, Long>();
        spent.put("retirement_recorded", recordRetirement(shard, generation, event) ? 1L : 0L);
        spent.put("concurrency", (long) m.flushConcurrency());
        spent.put("partitions", (long) parts);
        spent.put("open", millis(phases.open.sum()));
        spent.put("read", millis(phases.read.sum()));
        spent.put("decode", millis(phases.decode.sum()));
        spent.put("sort", millis(phases.sort.sum()));
        spent.put("read_wall", millis(read - started));
        spent.put("merge_write", millis(wrote - read));
        spent.put("publish", millis(System.nanoTime() - wrote));
        return task("flush", "published@" + generation, inputs.size(), inputBytes, outputs, started, spent);
    }

    /**
     * Reads, checks, decodes and sorts each input on its own thread: at most flush_concurrency files are open
     * and at most flush_read_bytes of undecoded input is held at once. No read starts after the round's deadline.
     */
    private List<List<SortedRun.Row>> readAll(Path directory, List<Layout.Segment> inputs, Phases phases) throws IOException {
        var m = config.maintenance();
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
        return Executors.newFixedThreadPool(Math.min(config.maintenance().flushConcurrency(), Math.max(1, tasks)), work -> {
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
            var id = UUID.randomUUID();
            var counted = new Counting(merged.chunk(config.maintenance().sstBytes()));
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

    private static Layout.Run run(UUID id, int level, SortedRun.Written written, long rows) {
        return new Layout.Run(id, level, written.bytes(), rows, written.bounds().lower(), written.bounds().upper(),
                written.minTs(), written.maxTs());
    }

    private static Task task(String kind, String outcome, int inputs, long inputBytes, List<Layout.Run> outputs, long started,
                             Map<String, Long> phases) {
        return new Task(kind, outcome, inputs, inputBytes, outputs.size(), outputs.stream().mapToLong(Layout.Run::bytes).sum(),
                outputs.stream().mapToLong(Layout.Run::rows).sum(), millis(System.nanoTime() - started), phases);
    }

    /**
     * Records the files a confirmed publication replaced, at a time after the confirmation and so after the landing.
     * A failure leaves the record to a later plan, which records a later time.
     */
    private boolean recordRetirement(Shard shard, long generation, LayoutEvent event) {
        var retirement = MetaStore.Retirement.of(generation, event, System.currentTimeMillis(), false);
        if (retirement == null) return false;
        try {
            metadata.retire(shard, retirement);
            return true;
        } catch (IOException | RuntimeException unavailable) {
            return false;
        }
    }

    private static ShardReport withCollection(ShardReport report, Collection collection) {
        return new ShardReport(report.shard(), report.leased(), report.generation(), report.segments(), report.level0(),
                report.level1(), report.tasks(), report.staleSegments(), report.failure(), collection);
    }

    // ---- Collection planning ----

    /** Candidates listed in a plan; the counts cover every file. */
    static final int PLAN_LISTED = 256;

    /**
     * Plans a collection: lists the storage directory, then takes a fresh layout, so a file published before the
     * layout's head read is referenced and a younger unpublished one is in progress. Events of the layout that replaced
     * files without a retirement get one dated now, which is after the head read that included them.
     */
    Collection plan(LayoutReader layouts, Shard shard, UUID storageId) throws IOException {
        var directory = config.cfsRoot().resolve(storageId.toString());
        var listed = new LinkedHashMap<String, long[]>();
        try (var files = Files.list(directory)) {
            for (var file : (Iterable<Path>) files::iterator) {
                String name = file.getFileName().toString();
                String kind = name.endsWith(".seg") ? "segment" : name.endsWith(".sst") ? "l0" : null;
                if (kind == null) continue;
                try {
                    var attributes = Files.readAttributes(file, java.nio.file.attribute.BasicFileAttributes.class);
                    listed.put(kind + ":" + name.substring(0, name.length() - 4),
                            new long[] {attributes.size(), attributes.lastModifiedTime().toMillis()});
                } catch (java.nio.file.NoSuchFileException gone) { /* removed while listing */ }
            }
        }
        var layout = layouts.fresh();
        long now = System.currentTimeMillis();
        var reads = config.reads();
        long grace = reads.retiredGraceMillis();
        long young = Math.max(config.maintenance().maxRuntimeMillis(), config.prepareTimeoutMillis()) + reads.clockSkewMillis();
        var referenced = new java.util.HashSet<String>();
        for (var segment : layout.segments()) referenced.add("segment:" + segment.id());
        for (var run : layout.level0()) referenced.add("l0:" + run.id());
        for (var run : layout.level1()) referenced.add("l1:" + run.id());

        var retirements = new java.util.TreeMap<Long, MetaStore.Retirement>();
        for (var retirement : metadata.retirements(shard)) retirements.put(retirement.generation(), retirement);
        String note = null;
        int backfilled = 0;
        long from = 0;
        var head = metadata.head(shard);
        List<LayoutEvent> events;
        try {
            events = metadata.events(shard, 0, layout.generation());
        } catch (MetaStore.MissingEvents removed) {
            from = Math.min(head.checkpoint(), layout.generation());
            events = metadata.events(shard, from, layout.generation());
            note = "events through " + from + " are gone; files they replaced without a retirement are orphans";
        }
        for (int i = 0; i < events.size(); i++) {
            long generation = from + i + 1;
            if (retirements.containsKey(generation)) continue;
            var retirement = MetaStore.Retirement.of(generation, events.get(i), System.currentTimeMillis(), true);
            if (retirement == null) continue;
            retirements.put(generation, metadata.retire(shard, retirement));
            backfilled++;
        }

        var listedFiles = new ArrayList<Candidate>();
        var retired = new java.util.HashSet<String>();
        int eligible = 0, protectedByGrace = 0, stillReferenced = 0, absent = 0, unchecked = 0;
        long eligibleBytes = 0;
        for (var retirement : retirements.values()) {
            if (retirement.generation() > layout.generation()) continue;
            long age = now - retirement.confirmedAt();
            for (var file : retirement.files()) {
                retired.add(file);
                String reason;
                if (referenced.contains(file)) { reason = "referenced by the current layout"; stillReferenced++; }
                else if (age < grace) { reason = "protected: retired " + age + " ms ago, grace " + grace + " ms"; protectedByGrace++; }
                else if (file.startsWith("l1:")) { reason = "eligible; object existence not checked"; unchecked++; eligible++; }
                else if (!listed.containsKey(file)) { reason = "absent from the storage directory"; absent++; }
                else {
                    reason = "eligible";
                    eligible++;
                    eligibleBytes += listed.get(file)[0];
                }
                if (listedFiles.size() < PLAN_LISTED) listedFiles.add(new Candidate(file, retirement.generation(), age, reason));
            }
        }
        int orphans = 0, inProgress = 0;
        long orphanBytes = 0;
        for (var entry : listed.entrySet()) {
            if (referenced.contains(entry.getKey()) || retired.contains(entry.getKey())) continue;
            long age = now - entry.getValue()[1];
            boolean recent = age < young;
            if (recent) inProgress++;
            else { orphans++; orphanBytes += entry.getValue()[0]; }
            if (listedFiles.size() < PLAN_LISTED)
                listedFiles.add(new Candidate(entry.getKey(), -1, age, recent ? "in progress: unpublished and younger than "
                        + young + " ms" : "orphan: never published or its retirement is gone; not deletable by rule"));
        }
        var census = new LinkedHashMap<String, Long>(metadata.census(shard));
        census.put("head_checkpoint", head.checkpoint());
        census.put("events_through_checkpoint", head.checkpoint());
        if (census.containsKey("checkpoints")) census.put("replaced_checkpoints", Math.max(0, census.get("checkpoints") - (head.checkpoint() > 0 ? 1 : 0)));
        return new Collection(layout.generation(), now, grace, young, retirements.size(), backfilled, eligible, protectedByGrace,
                stillReferenced, absent, unchecked, eligibleBytes, orphans, orphanBytes, inProgress, census, List.copyOf(listedFiles), note);
    }

    // ---- Level 0 to level 1 ----

    private boolean shouldLower(Layout layout) {
        var m = config.maintenance();
        long bytes = layout.level0().stream().mapToLong(Layout.Run::bytes).sum();
        return layout.level0().size() >= m.lowerMinRuns() || bytes >= m.lowerMinBytes();
    }

    private Task lower(LayoutReader layouts, Shard shard, UUID storageId, HeldLease held, Layout layout) throws IOException {
        long started = System.nanoTime();
        // Versions are immutable, so any subset of level 0 may be lowered; older runs first. The limit counts level 0
        // only: every lowering rewrites the level-1 runs its batch overlaps, so a batch that shrank as level 1 grew would
        // rewrite level 1 once per small batch.
        var level0 = new ArrayList<Layout.Run>();
        long level0Bytes = 0;
        for (var run : layout.level0()) {
            if (!level0.isEmpty() && level0Bytes + run.bytes() > config.maintenance().lowerMaxInputBytes()) break;
            level0.add(run);
            level0Bytes += run.bytes();
        }
        var level1 = overlapping(layout.level1(), level0);
        long inputBytes = level0Bytes + level1.stream().mapToLong(Layout.Run::bytes).sum();
        var all = new ArrayList<>(level0);
        all.addAll(level1);
        var directory = config.cfsRoot().resolve(storageId.toString());
        var opened = new ArrayList<SortedRun>();
        try {
            for (var run : all) opened.add(open(directory, storageId, run));
            var sources = new ArrayList<SortedRun.Rows>();
            for (var run : opened) sources.add(run.rows(null, false, null, false, false));
            var merged = new Merged(SortedRun.merge(sources, false));
            long totalRows = all.stream().mapToLong(Layout.Run::rows).sum();
            long rowBytes = Math.max(32, inputBytes / Math.max(1, totalRows));
            long estimate = Math.max(1, config.maintenance().sstBytes() / rowBytes);
            var outputs = new ArrayList<Layout.Run>();
            long emitted = 0, writing = 0, uploading = 0;
            while (merged.hasMore()) {
                var id = UUID.randomUUID();
                var local = Files.createTempFile(options.temporary(), "relive-l1-", ".sst");
                SortedRun.Written written;
                try {
                    Files.delete(local);
                    long began = System.nanoTime();
                    var counted = new Counting(merged.chunk(config.maintenance().sstBytes()));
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
                held.require();
            }
            long uploaded = System.nanoTime();
            var l0Ids = level0.stream().map(Layout.Run::id).toList();
            var l1Ids = level1.stream().map(Layout.Run::id).toList();
            var event = new LayoutEvent.Lower(UUID.randomUUID(), UUID.randomUUID(), l0Ids, l1Ids, outputs, System.currentTimeMillis());
            long generation = layouts.publish(event, held.lease, current -> {
                for (var id : l0Ids) if (current.level0().stream().noneMatch(run -> run.id().equals(id)))
                    throw new IOException("Lowering input left level 0: " + id);
                for (var id : l1Ids) if (current.level1().stream().noneMatch(run -> run.id().equals(id)))
                    throw new IOException("Lowering input left level 1: " + id);
                return true;
            });
            var spent = new LinkedHashMap<String, Long>();
            spent.put("retirement_recorded", recordRetirement(shard, generation, event) ? 1L : 0L);
            spent.put("merge_write", millis(writing));
            spent.put("upload", millis(uploading));
            spent.put("publish", millis(System.nanoTime() - uploaded));
            return task("lower", "published@" + generation, all.size(), inputBytes, outputs, started, spent);
        } finally {
            SortedRun.closeAll(opened);
        }
    }

    private static List<Layout.Run> overlapping(List<Layout.Run> level1, List<Layout.Run> inputs) {
        String lower = inputs.stream().map(Layout.Run::lower).min(Comparator.naturalOrder()).orElseThrow();
        String upper = inputs.stream().map(Layout.Run::upper).max(Comparator.naturalOrder()).orElseThrow();
        return level1.stream().filter(run -> run.lower().compareTo(upper) <= 0 && run.upper().compareTo(lower) >= 0).toList();
    }

    private SortedRun open(Path directory, UUID storageId, Layout.Run run) throws IOException {
        var input = run.level() == 0 ? new SortedRun.FileInput(directory.resolve(run.id() + ".sst"), run.bytes(), new CfsIo())
                : new ReadAhead(objects.open(ReliveClient.objectName(storageId, run.id()), run.bytes()));
        return new SortedRun(input);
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

    private void checkpoint(LayoutReader layouts, Shard shard) throws IOException {
        var layout = layouts.fresh();
        long checkpointed = metadata.head(shard).checkpoint();
        if (layout.generation() - checkpointed >= config.maintenance().checkpointEvents())
            metadata.writeCheckpoint(shard, layout);
    }
}
