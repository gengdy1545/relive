package org.relive;

import org.relive.MetaStore.Lease;
import org.relive.MetaStore.Shard;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * One bounded maintenance round over an index: sealed segments become level-0 SSTs, level-0 SSTs become
 * nonoverlapping level-1 SSTs in object storage, and long event logs get a checkpoint. Work is serialized
 * per shard by a lease, and every publication is conditional on that lease and on its inputs still being current.
 * It is independent of how the process is started.
 */
public final class Maintenance {
    /**
     * {@code plan} reports eligible files and records missing retirements without deleting files.
     * Only an exclusive, single-shard {@code collect} round can reclaim files.
     */
    public record Options(List<String> shards, Path temporary, boolean flush, boolean lower, boolean checkpoint, boolean plan,
                          boolean collect) {
        public Options(List<String> shards, Path temporary, boolean flush, boolean lower, boolean checkpoint, boolean plan) {
            this(shards, temporary, flush, lower, checkpoint, plan, false);
        }
        public Options {
            shards = List.copyOf(shards);
            if (collect && (flush || lower || checkpoint || plan || shards.size() != 1))
                throw new IllegalArgumentException("Collection requires one shard and an exclusive collection round");
        }
        public Options(List<String> shards, Path temporary, boolean flush, boolean lower, boolean checkpoint) {
            this(shards, temporary, flush, lower, checkpoint, false);
        }
        public static Options all(Path temporary) { return new Options(List.of(), temporary, true, true, true, false); }
    }

    /**
     * {@code phases} are milliseconds; a flush's open, read, decode and sort are summed over its reading threads,
     * and a pipelined lower's {@code upload} is summed over its upload threads while {@code upload_wait} tracks merge-thread wait.
     */
    public record Task(String kind, String outcome, int inputs, long inputBytes, int outputs, long outputBytes,
                       long outputRows, long millis, Map<String, Long> phases, LowerInputs selection) {
        public Task(String kind, String outcome, int inputs, long inputBytes, int outputs, long outputBytes,
                    long outputRows, long millis, Map<String, Long> phases) {
            this(kind, outcome, inputs, inputBytes, outputs, outputBytes, outputRows, millis, phases, null);
        }
    }

    /** The run ID ties both inclusive key bounds to its flush event without logging application keys. */
    public record InputOverlap(UUID id, long bytes, int overlappingFiles, long overlappingBytes) {}
    public record LowerInputs(List<InputOverlap> level0, long level0Bytes, List<UUID> level1, long level1Bytes,
                              long gapBytes, int joinedFiles) {}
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
    private final MaintenanceDispatch dispatch;
    private final String owner = "maintainer-" + UUID.randomUUID();
    private final ScheduledExecutorService heartbeat = Executors.newSingleThreadScheduledExecutor(work -> {
        var thread = new Thread(work, "relive-lease");
        thread.setDaemon(true);
        return thread;
    });

    private Maintenance(ReliveClientConfig config, MetaStore metadata, ObjectStore objects, Options options,
                        MaintenanceDispatch dispatch) {
        this.dispatch = dispatch;
        this.config = config;
        this.metadata = metadata;
        this.objects = objects;
        this.options = options;
        this.deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(config.maintenance().maxRuntimeMillis());
    }

    /** Runs one round and returns one report per shard; a failed shard reports its first failure and the round continues. */
    public static List<ShardReport> runOnce(ReliveClientConfig config, Options options) throws IOException {
        return runOnce(config, options, null);
    }

    /** With an explicit remote dispatch, all file transformations run on workers. No local fallback. */
    public static List<ShardReport> runOnce(ReliveClientConfig config, Options options, MaintenanceDispatch dispatch)
            throws IOException {
        try (var metadata = DynamoMetaStore.connect(config.metastore())) {
            var objects = config.objectStore() == null ? null : S3ObjectStore.connect(config.objectStore());
            try {
                return new Maintenance(config, metadata, objects, options, dispatch).run();
            } finally {
                if (objects != null) objects.close();
            }
        }
    }

    /** As {@link #runOnce}, with injected metadata and object storage. */
    static List<ShardReport> runOnce(ReliveClientConfig config, Options options, MetaStore metadata, ObjectStore objects)
            throws IOException {
        return runOnce(config, options, metadata, objects, null);
    }

    static List<ShardReport> runOnce(ReliveClientConfig config, Options options, MetaStore metadata, ObjectStore objects,
                                     MaintenanceDispatch dispatch) throws IOException {
        return new Maintenance(config, metadata, objects, options, dispatch).run();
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
                boolean checkpointAttempted = false;
                try {
                    boolean progress = true;
                    long maxRuntimeNanos = TimeUnit.MILLISECONDS.toNanos(config.maintenance().maxRuntimeMillis());
                    long checkpointReserve = options.checkpoint()
                            ? Math.min(TimeUnit.SECONDS.toNanos(5), maxRuntimeNanos / 10) : 0L;
                    long maxFlushNanos = 0;
                    int lowersCompleted = 0;
                    double maxLowerNanosPerWorkByte = 0.0;
                    while (progress && deadline - System.nanoTime() > 0) {
                        layout = layouts.fresh();
                        long remaining = deadline - System.nanoTime();
                        if (options.flush() && shouldFlush(layout)) {
                            if (!tasks.isEmpty() && remaining < checkpointReserve + maxFlushNanos) break;
                            long started = System.nanoTime();
                            tasks.add(flush(layouts, storageId, held, layout));
                            maxFlushNanos = Math.max(maxFlushNanos, System.nanoTime() - started);
                        } else if (options.lower() && objects != null && shouldLower(layout)) {
                            var selection = selectAndPlanLower(storageId, layout);
                            int expectedWorkers = MaintenanceDispatch.expectedLocalWorkers(dispatch, config, objects, selection);
                            long effectiveBytes = selection.effectiveInputBytes();
                            double speedup = effectiveSpeedup(expectedWorkers);
                            if (lowersCompleted > 0) {
                                long est = (long) Math.ceil(effectiveBytes * maxLowerNanosPerWorkByte / speedup * 1.15);
                                if (remaining < checkpointReserve + est) break;
                            } else if (!tasks.isEmpty() && remaining < maxRuntimeNanos / 2) {
                                // Conservative 30 MiB/s cold single-worker estimate; never blocks fresh rounds or >=50% budget.
                                long coldEst = (long) Math.ceil((effectiveBytes / (30.0 * (1L << 20))) * 1e9 / speedup);
                                if (remaining < checkpointReserve + coldEst) break;
                            }
                            long started = System.nanoTime();
                            var done = lower(layouts, storageId, held, selection);
                            long elapsed = System.nanoTime() - started;
                            tasks.add(done);
                            lowersCompleted++;
                            long actualWorkers = done.phases().getOrDefault("local_concurrency", (long) expectedWorkers);
                            double perWorkByte = elapsed * effectiveSpeedup((int) Math.max(1L, actualWorkers))
                                    / Math.max(1L, effectiveBytes);
                            maxLowerNanosPerWorkByte = Math.max(maxLowerNanosPerWorkByte, perWorkByte);
                        } else {
                            progress = false;
                        }
                    }
                    if (options.checkpoint()) {
                        checkpointAttempted = true;
                        checkpoint(layouts, shard);
                    }
                    if (options.plan()) collection = plan(layouts, shard, storageId);
                    if (options.collect()) {
                        long started = System.nanoTime();
                        // Repair missing retirements first. Backfilled retirements get a new, full grace period.
                        plan(layouts, shard, storageId);
                        var gc = MaintenanceGc.collect(config.cfsRoot().resolve(storageId.toString()), storageId, metadata,
                                objects, held.lease, layouts.fresh(), System.currentTimeMillis(), config.reads().retiredGraceMillis(),
                                config.reads().clockSkewMillis(), () -> {
                                    held.require();
                                    if (deadline - System.nanoTime() <= 0) throw new IOException("Collection deadline reached");
                                });
                        tasks.add(task("collect", "completed", 0, 0, List.of(), started,
                                Map.of("retired", gc.retired(), "abandoned", gc.abandoned(),
                                        "protected_attempts", gc.protectedAttempts()), null));
                    }
                } catch (IOException | RuntimeException error) {
                    if (!tasks.isEmpty() && options.checkpoint() && !checkpointAttempted
                            && !held.lost.get() && !isLeaseLost(error)) {
                        try { checkpoint(layouts, shard); }
                        catch (IOException | RuntimeException suppressed) { error.addSuppressed(suppressed); }
                    }
                    throw error;
                }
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

    private Task flush(LayoutReader layouts, UUID storageId, HeldLease held, Layout layout) throws IOException {
        long started = System.nanoTime();
        var m = config.maintenance();
        var inputs = new ArrayList<Layout.Segment>();
        long inputBytes = 0;
        for (var segment : sealed(layout)) {
            if (!inputs.isEmpty() && inputBytes + segment.length() > m.flushMaxInputBytes()) break;
            inputs.add(segment);
            inputBytes += segment.length();
        }
        return execute(layouts, held, storageId, inputs, null, started);
    }

    private static long millis(long nanos) { return TimeUnit.NANOSECONDS.toMillis(nanos); }

    private static Task task(String kind, String outcome, int inputs, long inputBytes, List<Layout.Run> outputs, long started,
                             Map<String, Long> phases, LowerInputs selection) {
        return new Task(kind, outcome, inputs, inputBytes, outputs.size(), outputs.stream().mapToLong(Layout.Run::bytes).sum(),
                outputs.stream().mapToLong(Layout.Run::rows).sum(), millis(System.nanoTime() - started), phases, selection);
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

    private static double effectiveSpeedup(int workers) {
        return workers <= 1 ? 1.0 : 1.0 + 0.75 * (workers - 1);
    }

    private static long satMul(long factor, long value) {
        return value > Long.MAX_VALUE / factor ? Long.MAX_VALUE : factor * value;
    }

    private Selection selectAndPlanLower(UUID storageId, Layout layout) throws IOException {
        var limits = config.maintenance();
        long maxGap = Math.max(satMul(2L, limits.sstBytes()), limits.lowerBatchBytes() / 2);
        long maxTotal = Math.max(satMul(4L, limits.lowerMaxInputBytes()), 2L << 30);
        var raw = select(layout.level0(), layout.level1(), limits.lowerBatchBytes(), limits.lowerMaxInputBytes(),
                maxGap, maxTotal);
        if (dispatch != null) return raw;
        return planLower(config.cfsRoot().resolve(storageId.toString()), raw, limits.sstBytes());
    }

    private Task lower(LayoutReader layouts, UUID storageId, HeldLease held, Selection selection) throws IOException {
        long started = System.nanoTime();
        return execute(layouts, held, storageId, List.of(), selection, started);
    }

    static LayoutEvent fitEvent(LayoutEvent event) {
        if (event instanceof LayoutEvent.Lower lower && lower.outputs().stream().anyMatch(r -> r.tailBytes() != 0)
                && event.encode().getBytes(java.nio.charset.StandardCharsets.UTF_8).length > 390 * 1024)
            return new LayoutEvent.Lower(lower.id(), lower.task(), lower.level0(), lower.level1(),
                    lower.outputs().stream().map(Layout.Run::withoutTail).toList(), lower.at());
        return event;
    }

    private Task execute(LayoutReader layouts, HeldLease held, UUID storageId, List<Layout.Segment> segments,
                         Selection selection, long started) throws IOException {
        var lease = held.lease;
        var job = UUID.randomUUID();
        var result = MaintenanceDispatch.execute(dispatch, config, storageId, options.temporary(), objects,
                lease, job, segments, selection, deadline, held::require);
        var outputs = result.outputs();
        var phases = new LinkedHashMap<>(result.phases());
        if (selection != null && selection.skippedFiles() > 0) {
            phases.put("skipped_l1_files", (long) selection.skippedFiles());
            phases.put("skipped_l1_bytes", selection.skippedBytes());
        }
        long publishing = System.nanoTime();
        var inputs = selection == null ? null : selection.inputs();
        LayoutEvent event = fitEvent(selection == null
                ? new LayoutEvent.Flush(job, job, segments.stream().map(Layout.Segment::id).toList(), outputs, System.currentTimeMillis())
                : new LayoutEvent.Lower(job, job, selection.level0().stream().map(Layout.Run::id).toList(),
                        inputs.level1(), outputs, System.currentTimeMillis()));
        // Leave room for partition/sort keys and attributes in the DynamoDB item.
        if (event.encode().getBytes(java.nio.charset.StandardCharsets.UTF_8).length > 390 * 1024)
            throw new IOException("Maintenance event exceeds DynamoDB budget");
        held.require();
        long generation = layouts.publish(event, lease, current -> {
            held.require();
            if (deadline - System.nanoTime() <= 0) throw new IOException("Maintenance publication deadline reached");
            if (selection == null) {
                for (var segment : segments)
                    if (!segment.equals(current.segment(segment.id()))) throw new IOException("Flush input changed");
            } else if (!current.level0().containsAll(selection.level0())
                    || !current.level1().containsAll(selection.envelopeLevel1())
                    || !new java.util.HashSet<>(overlapping(current.level1(), selection.level0()))
                    .equals(new java.util.HashSet<>(selection.envelopeLevel1()))) {
                throw new IOException("Compaction inputs changed");
            }
            try { current.apply(event); }
            catch (IllegalArgumentException invalid) { throw new IOException("Invalid maintenance replacement", invalid); }
            return true;
        });
        phases.put("retirement_recorded", recordRetirement(lease.shard(), generation, event) ? 1L : 0L);
        phases.put("publish", millis(System.nanoTime() - publishing));
        if (dispatch != null) MaintenanceGc.confirm(config.cfsRoot().resolve(storageId.toString()), lease, job, outputs);
        return task(selection == null ? "flush" : "lower", "published@" + generation,
                inputs == null ? segments.size() : selection.level0().size() + selection.level1().size(),
                inputs == null ? segments.stream().mapToLong(Layout.Segment::length).sum()
                        : inputs.level0Bytes() + inputs.level1Bytes(), outputs, started, phases, inputs);
    }

    /** One disjoint half-open key band {@code [from, to)} and the L1 runs replaced inside it. */
    record Band(String from, String to, List<Layout.Run> level1) {
        Band { level1 = List.copyOf(level1); }
    }

    record Selection(List<Layout.Run> level0, List<Layout.Run> level1, List<Layout.Run> envelopeLevel1,
                     List<Band> bands, LowerInputs inputs, int skippedFiles, long skippedBytes) {
        Selection(List<Layout.Run> level0, List<Layout.Run> level1, LowerInputs inputs) {
            this(level0, level1, level1, List.of(new Band(null, null, level1)), inputs, 0, 0L);
        }

        long effectiveInputBytes() { return inputs.level0Bytes() + inputs.level1Bytes(); }
    }

    // Preserve FIFO, including progress on a single oversized run. Never extend a batch past the hard limit,
    // and stop extending before an inter-L0 gap or L1 explosion when adding a run pulls in additional L1 bytes.
    private static List<Layout.Run> batch(List<Layout.Run> runs, List<Layout.Run> existing, long target,
                                          long maxGapBytes, long maxTotalBytes) {
        int count = 0;
        long remaining = target;
        long curL0Bytes = 0;
        long curGapBytes = 0;
        long curL1Bytes = 0;
        boolean bounded = maxGapBytes < Long.MAX_VALUE || maxTotalBytes < Long.MAX_VALUE;
        for (var run : runs) {
            if (count > 0 && run.bytes() > remaining) break;
            if (count > 0 && bounded && !existing.isEmpty()) {
                var candidate = runs.subList(0, count + 1);
                var candL1 = overlapping(existing, candidate);
                long candL1Bytes = bytes(candL1);
                if (candL1Bytes > curL1Bytes) {
                    long candGap = gapBytes(candidate, candL1);
                    if ((candGap > curGapBytes && candGap > maxGapBytes)
                            || (curL0Bytes + run.bytes() + candL1Bytes > maxTotalBytes)) {
                        break;
                    }
                    curGapBytes = candGap;
                    curL1Bytes = candL1Bytes;
                } else if (curGapBytes > 0) {
                    curGapBytes = gapBytes(candidate, candL1);
                }
            } else if (bounded && !existing.isEmpty()) {
                var firstOnly = runs.subList(0, 1);
                var l1 = overlapping(existing, firstOnly);
                curL1Bytes = bytes(l1);
                curGapBytes = gapBytes(firstOnly, l1);
            }
            remaining -= run.bytes();
            curL0Bytes += run.bytes();
            count++;
        }
        return runs.subList(0, count);
    }

    private static long gapBytes(List<Layout.Run> chosen, List<Layout.Run> envelope) {
        long gap = 0;
        for (var prior : envelope) {
            boolean hit = false;
            for (var run : chosen) {
                if (run.overlaps(prior)) { hit = true; break; }
            }
            if (!hit) gap += prior.bytes();
        }
        return gap;
    }

    private static long bytes(List<Layout.Run> runs) {
        return runs.stream().mapToLong(Layout.Run::bytes).sum();
    }

    static Selection select(List<Layout.Run> queue, List<Layout.Run> existing, long target, long limit) {
        return select(queue, existing, target, limit, Long.MAX_VALUE, Long.MAX_VALUE);
    }

    static Selection select(List<Layout.Run> queue, List<Layout.Run> existing, long target, long limit,
                            long maxGapBytes, long maxTotalBytes) {
        var first = batch(queue, existing, target, maxGapBytes, maxTotalBytes);
        var old = overlapping(existing, first);
        long oldBytes = bytes(old);
        long fresh = bytes(first);
        int joined = 0;
        if (target < limit && first.size() < queue.size() && oldBytes > fresh) {
            var next = batch(queue.subList(first.size(), queue.size()), List.of(), target, Long.MAX_VALUE, Long.MAX_VALUE);
            long extra = bytes(next);
            // The second batch must fit wholly inside the first envelope, and independently touch
            // exactly the same expensive L1 inputs. Thus joining cannot pull another L1 file in.
            if (extra <= limit - fresh && oldBytes > fresh + extra && contains(first, next)
                    && overlapping(old, next).size() == old.size()) {
                joined = next.size();
                fresh += extra;
            }
        }
        var chosen = List.copyOf(queue.subList(0, first.size() + joined));
        return new Selection(chosen, old, buildLowerInputs(chosen, old, fresh, oldBytes, joined));
    }

    private static LowerInputs buildLowerInputs(List<Layout.Run> chosen, List<Layout.Run> old,
                                                long fresh, long oldBytes, int joined) {
        var touched = new java.util.HashSet<UUID>();
        var overlaps = new ArrayList<InputOverlap>();
        for (var run : chosen) {
            int files = 0;
            long size = 0;
            for (var prior : old) {
                if (!run.overlaps(prior)) continue;
                touched.add(prior.id());
                files++;
                size += prior.bytes();
            }
            overlaps.add(new InputOverlap(run.id(), run.bytes(), files, size));
        }
        long gap = old.stream().filter(r -> !touched.contains(r.id())).mapToLong(Layout.Run::bytes).sum();
        return new LowerInputs(List.copyOf(overlaps), fresh, old.stream().map(Layout.Run::id).toList(),
                oldBytes, gap, joined);
    }

    /**
     * Refines a local lower selection by probing local L0 SST directories (and at most one boundary block per gap)
     * to identify maximal contiguous untouched L1 runs of at least {@code 2 * sstBytes}. Untouched L1 runs stay in
     * {@code envelopeLevel1} for publication safety but are excluded from {@code level1} and never opened or rewritten.
     */
    static Selection planLower(Path storageDir, Selection raw, long sstBytes) throws IOException {
        var envelope = raw.envelopeLevel1().stream().sorted(Comparator.comparing(Layout.Run::lower)).toList();
        long minSkipBytes = 2L * sstBytes;
        if (envelope.size() < 2 || bytes(envelope) < minSkipBytes) return raw;
        boolean[] touched = new boolean[envelope.size()];
        var opened = new ArrayList<SortedRun>(raw.level0().size());
        try {
            for (var l0 : raw.level0()) {
                var run = SortedRun.forMerge(new SortedRun.FileInput(storageDir.resolve(l0.id() + ".sst"), l0.bytes(), new CfsIo()));
                opened.add(run);
                run.verifyDirectory(l0);
                run.markOverlapping(l0, envelope, touched);
            }
            boolean[] skip = markSkippableRuns(envelope, touched, minSkipBytes);
            if (!anyTrue(skip)) return raw;

            // Anti-fragmentation: if an untouched prefix/suffix leaves a tiny L0-only island (< sstBytes / 2),
            // absorb the adjacent boundary L1 file so lower never emits tiny orphan L1 SSTs.
            if (skip[0]) {
                long est = estimateL0Bytes(raw.level0(), opened, null, envelope.get(0).lower());
                if (est < sstBytes / 2) {
                    touched[0] = true;
                    skip = markSkippableRuns(envelope, touched, minSkipBytes);
                }
            }
            int lastIdx = envelope.size() - 1;
            if (skip[lastIdx]) {
                String tailFrom = envelope.get(lastIdx).upper() + "00";
                long est = estimateL0Bytes(raw.level0(), opened, tailFrom, null);
                if (est < sstBytes / 2) {
                    touched[lastIdx] = true;
                    skip = markSkippableRuns(envelope, touched, minSkipBytes);
                }
            }
            if (!anyTrue(skip)) return raw;

            var bands = new ArrayList<Band>();
            var replaced = new ArrayList<Layout.Run>();
            int skippedFiles = 0;
            long skippedBytes = 0;
            int n = envelope.size();
            int i = 0;
            String curFrom = null;
            // Leading L0-only island when skip[0] is true (min(L0.lower) < envelope[0].lower()).
            if (skip[0]) {
                bands.add(new Band(null, envelope.get(0).lower(), List.of()));
                while (i < n && skip[i]) {
                    skippedFiles++;
                    skippedBytes += envelope.get(i).bytes();
                    i++;
                }
                curFrom = envelope.get(i - 1).upper() + "00";
            }
            while (i < n) {
                var bandL1 = new ArrayList<Layout.Run>();
                while (i < n && !skip[i]) {
                    bandL1.add(envelope.get(i));
                    replaced.add(envelope.get(i));
                    i++;
                }
                String curTo = i < n ? envelope.get(i).lower() : null;
                if (curFrom != null && curTo != null && curFrom.compareTo(curTo) >= 0) return raw;
                bands.add(new Band(curFrom, curTo, bandL1));
                if (i < n) {
                    while (i < n && skip[i]) {
                        skippedFiles++;
                        skippedBytes += envelope.get(i).bytes();
                        i++;
                    }
                    curFrom = envelope.get(i - 1).upper() + "00";
                }
            }
            // Trailing L0-only island when skip[n-1] is true (max(L0.upper) > envelope[n-1].upper()).
            if (skip[n - 1]) {
                bands.add(new Band(curFrom, null, List.of()));
            }
            if (skippedFiles == 0) return raw;
            long replacedBytes = bytes(replaced);
            var updatedInputs = buildLowerInputs(raw.level0(), replaced, raw.inputs().level0Bytes(),
                    replacedBytes, raw.inputs().joinedFiles());
            return new Selection(raw.level0(), List.copyOf(replaced), envelope, List.copyOf(bands),
                    updatedInputs, skippedFiles, skippedBytes);
        } finally {
            SortedRun.closeAll(opened);
        }
    }

    private static boolean[] markSkippableRuns(List<Layout.Run> envelope, boolean[] touched, long minSkipBytes) {
        int n = envelope.size();
        boolean[] skip = new boolean[n];
        int i = 0;
        while (i < n) {
            if (touched[i]) { i++; continue; }
            int start = i;
            long sum = 0;
            while (i < n && !touched[i]) sum += envelope.get(i++).bytes();
            if (sum >= minSkipBytes) {
                for (int k = start; k < i; k++) skip[k] = true;
            }
        }
        return skip;
    }

    private static boolean anyTrue(boolean[] flags) {
        for (boolean f : flags) if (f) return true;
        return false;
    }

    private static long estimateL0Bytes(List<Layout.Run> level0, List<SortedRun> opened, String from, String to) {
        long sum = 0;
        for (int k = 0; k < level0.size(); k++) {
            var ref = level0.get(k);
            if (from != null && ref.upper().compareTo(from) < 0) continue;
            if (to != null && ref.lower().compareTo(to) >= 0) continue;
            sum += opened.get(k).estimateBytesInRange(from, to);
        }
        return sum;
    }

    private static boolean contains(List<Layout.Run> first, List<Layout.Run> next) {
        String lower = first.stream().map(Layout.Run::lower).min(Comparator.naturalOrder()).orElseThrow();
        String upper = first.stream().map(Layout.Run::upper).max(Comparator.naturalOrder()).orElseThrow();
        return next.stream().allMatch(r -> lower.compareTo(r.lower()) <= 0 && upper.compareTo(r.upper()) >= 0);
    }

    private static List<Layout.Run> overlapping(List<Layout.Run> level1, List<Layout.Run> inputs) {
        String lower = inputs.stream().map(Layout.Run::lower).min(Comparator.naturalOrder()).orElseThrow();
        String upper = inputs.stream().map(Layout.Run::upper).max(Comparator.naturalOrder()).orElseThrow();
        return level1.stream().filter(run -> run.lower().compareTo(upper) <= 0 && run.upper().compareTo(lower) >= 0).toList();
    }

    private static boolean isLeaseLost(Throwable error) {
        for (Throwable current = error; current != null; current = current.getCause())
            if (current instanceof MetaStore.LeaseLost) return true;
        return false;
    }

    private void checkpoint(LayoutReader layouts, Shard shard) throws IOException {
        var layout = layouts.fresh();
        long checkpointed = metadata.head(shard).checkpoint();
        if (layout.generation() - checkpointed >= config.maintenance().checkpointEvents())
            metadata.writeCheckpoint(shard, layout);
    }
}
