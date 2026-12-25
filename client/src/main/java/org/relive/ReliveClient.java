package org.relive;

import org.relive.MetaStore.IndexCatalog;
import org.relive.MetaStore.Shard;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;

import static java.nio.file.LinkOption.NOFOLLOW_LINKS;

/**
 * Embedded versioned index client. Writes append to this client's own segment per shard; reads combine
 * the growing segments and SSTs of a complete, bounded-age layout. Every query sees prior acknowledged writes.
 */
public final class ReliveClient implements AutoCloseable {
    /** Receives one read's entries in scan order. */
    public interface ReadSink {
        void begin(long ts, int scans);
        void entry(int scan, Protocol.Entry entry);
    }

    /** One write gave different values for a version, or another input holds the index. */
    public static final class Conflict extends IllegalArgumentException {
        public Conflict(String message) { super(message); }
    }

    private static final long CLOSE_TIMEOUT_MILLIS = 30_000;
    /** Publications of one initialization candidate before an unknown outcome is left to the caller. */
    static final int INITIALIZATION_ATTEMPTS = 3;
    private static final Executor IO = IoExecutor.POOL;

    private final ReliveClientConfig config;
    private final boolean batchPoints = Boolean.getBoolean("relive.experimental.batchPoints");
    private final boolean openingPoints = Boolean.getBoolean("relive.experimental.openingPoints");
    private final boolean dropLevel1Bloom;
    private final boolean adaptiveTilePrefetch;
    private final MetaStore metadata;
    private final Path directory;
    private final UUID storageId;
    /** Clients with equal locations read the same metadata and share layouts. */
    private final Object layoutLocation;
    private final UUID clientId = UUID.randomUUID();
    private final String owner;
    /** This host's boot and the device of the mount superblock holding the index's files; null when unknown. */
    private final String mount;
    private final ObjectStore objects;
    private final boolean readOnly;
    private final ReadCache cache;
    private final ExecutorService background = java.util.concurrent.Executors.newCachedThreadPool(work -> {
        var thread = new Thread(work, "relive-rotation");
        thread.setDaemon(true);
        return thread;
    });
    private final ConcurrentHashMap<Shard, LayoutReader> layouts = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<Shard, ShardWriter> writers = new ConcurrentHashMap<>();
    private final ClientMetrics metrics = new ClientMetrics();
    private volatile boolean closed;

    /**
     * Cumulative counters of this client. {@code timings} maps a step to a histogram of count, failed, bytes,
     * microseconds and 32 power-of-two microsecond buckets: encode, writer_wait (from asking for the writer until the
     * write of the record holding the request began), append_write and append_fsync (per record, which may hold several
     * requests), rotation (spare wait and publication of a rotation), spare_wait, activation_wait, initial_activation_wait, and prepare
     * with its parts prepare_create and prepare_register. For each of {@code level0} and {@code level1}, {@code _size}
     * times input size checks, {@code _open_read} the tail and any directory continuation, and {@code _data_read}
     * subsequent block ranges. Range samples count returned bytes, including short responses. Throws, missing and
     * wrong-length responses count as failed calls. Validation after the input returns is outside these timings.
     * {@code reads} counts, summed over scans, the files of each
     * kind ({@code active}, {@code ready}, {@code sealed}, {@code level0}, {@code level1}) in a query's layout ({@code layout_*}) and
     * those its descriptors leave as candidates ({@code candidate_*}); SSTs excluded by a point scan's Bloom filter
     * ({@code bloom_negative_*}) and SSTs whose blocks a scan searches ({@code searched_*}); and opens, read requests
     * and bytes read of segment files, level-0 SST files and level-1 objects. A file read through the process cache
     * counts toward the client that opened it.
     */
    public record Stats(long databaseRequests, long publications, long publicationRetries, long queries,
                        long writes, long writtenRows, long appendedBytes, long preparedSegments, long preparationFailures,
                        long rotations, long rotationFailures, long spareWaitsInFlight, long spareWaitsAfterFailure, long activationWaitingWrites,
                        long sealedSegments, long sealFailures, long metadataNanos, long segmentReadNanos,
                        long queryNanos, long runOpens, Map<String, Long> reads, Map<String, long[]> timings,
                        Map<String, long[]> fineTimings) {}

    /**
     * {@code fineTimings} holds every histogram of {@code timings} and the write and query stages in the fine layout
     * (count, nanoseconds, maximum, then buckets; see {@code Latency}): append_normal, append_rotating and
     * append_behind_rotation split a write's time under its writer's lock by whether it rotated, waited behind a
     * rotation, or neither; query_layout, query_select, query_growing, query_sealed, query_sst, query_merge and
     * query_total are the stages of a read. Stages overlap where they run concurrently, so they do not add up.
     */
    public Stats stats() {
        var m = metrics;
        return new Stats(metadata.requestCount(), m.publications.sum(), m.publicationRetries.sum(), m.queries.sum(),
                m.writes.sum(), m.writtenRows.sum(), m.appendedBytes.sum(), m.prepared.sum(), m.preparationFailures.sum(),
                m.rotations.sum(), m.rotationFailures.sum(), m.spareWaitsInFlight.sum(), m.spareWaitsAfterFailure.sum(), m.activationWaitingWrites.sum(),
                m.sealed.sum(), m.sealFailures.sum(), m.metadataNanos.sum(), m.segmentNanos.sum(), m.queryNanos.sum(),
                m.runOpens.sum(), m.reads(), m.timings(), m.fineTimings());
    }

    /**
     * Process-wide state shared by every client: the read cache's accounting ({@code read_cache}), segment tail and
     * decoding counters ({@code segments}), each shared layout's counters ({@code layouts}) and fine histograms of tail
     * reads and decoding ({@code fine}). Cumulative; take differences of snapshots.
     */
    public static Map<String, Object> processStats() {
        var out = new LinkedHashMap<String, Object>();
        var cache = ReadCache.shared();
        out.put("read_cache", cache == null ? Map.of() : cache.snapshot());
        out.put("segments", ProcessMetrics.snapshot());
        out.put("layout_cache", LayoutCache.totals());
        out.put("layouts", LayoutCache.stats());
        out.put("metadata_requests", MetaMetrics.snapshot());
        out.put("fine", ProcessMetrics.fine());
        out.put("experimental", Map.of(
                "drop_level1_bloom", Boolean.getBoolean("relive.experimental.dropLevel1Bloom"),
                "directory_hints", Boolean.getBoolean("relive.experimental.directoryHints"),
                "adaptive_tile_prefetch", Boolean.getBoolean("relive.experimental.adaptiveTilePrefetch")));
        return out;
    }

    /** Provisions the metadata table, catalog and empty shard layouts. */
    public static IndexCatalog initialize(ReliveClientConfig config) throws IOException {
        validateRoot(config);
        try (var metadata = DynamoMetaStore.connect(config.metastore())) {
            metadata.ensureTable(30_000);
            return initialize(config, metadata);
        }
    }

    /** Opens existing index state using the configured metadata backend. */
    public static ReliveClient open(ReliveClientConfig config) throws IOException {
        validateRoot(config);
        return openExisting(config, DynamoMetaStore.connect(config.metastore()));
    }

    /** Opens existing index state using an injected metadata backend, owned by this call. */
    public static ReliveClient open(ReliveClientConfig config, MetaStore metadata) throws IOException {
        try {
            validateRoot(config);
        } catch (IOException | RuntimeException error) {
            metadata.close();
            throw error;
        }
        return openExisting(config, metadata);
    }

    static IndexCatalog initialize(ReliveClientConfig config, MetaStore metadata) throws IOException {
        var existing = metadata.catalog(config.index());
        IndexCatalog catalog;
        if (existing.isPresent()) {
            catalog = existing.get();
        } else {
            var candidate = new IndexCatalog(config.index(), UUID.randomUUID(), config.shards());
            var directory = config.cfsRoot().resolve(candidate.storageId().toString());
            Files.createDirectory(directory);
            try (var root = java.nio.channels.FileChannel.open(config.cfsRoot(), java.nio.file.StandardOpenOption.READ)) {
                root.force(true);
            }
            catalog = publish(metadata, candidate);
            // Another initializer's catalog was published, so no catalog can name this candidate's directory.
            if (!catalog.storageId().equals(candidate.storageId())) {
                try {
                    Files.delete(directory);
                } catch (IOException ignored) {
                    // An unreferenced directory costs only its entry.
                }
            }
        }
        verifyCatalog(config, catalog);
        return catalog;
    }

    /**
     * Publishes the candidate or returns the catalog published first. An unknown outcome is retried with the same
     * candidate, so a publication that lands late and its retry name one directory. When the outcome stays unknown
     * the directory is kept, since a late publication may still name it.
     */
    private static IndexCatalog publish(MetaStore metadata, IndexCatalog candidate) throws IOException {
        for (int attempt = 1; ; attempt++) {
            try {
                return metadata.initialize(candidate);
            } catch (MetaStore.UnknownOutcome unknown) {
                if (attempt == INITIALIZATION_ATTEMPTS) throw unknown;
                DynamoMetaStore.pause(100L * attempt);
            }
        }
    }

    static ReliveClient openExisting(ReliveClientConfig config, MetaStore metadata) throws IOException {
        return openExisting(config, metadata, false);
    }

    /** Connects configured object storage, transferring both storage connections to the client. */
    static ReliveClient openExisting(ReliveClientConfig config, MetaStore metadata, boolean readOnly) throws IOException {
        ObjectStore objects;
        try {
            objects = config.objectStore() == null ? null : S3ObjectStore.connect(config.objectStore());
        } catch (IOException | RuntimeException error) {
            metadata.close();
            throw error;
        }
        return openExisting(config, metadata, objects, readOnly);
    }

    /**
     * Opens a client that never writes: it prepares no segment and holds no writer, while reads use the same shared
     * layout cache and growing tails as any other client.
     */
    public static ReliveClient openReader(ReliveClientConfig config) throws IOException {
        validateRoot(config);
        return openExisting(config, DynamoMetaStore.connect(config.metastore()), true);
    }

    /** Opens the catalog using owned storage connections; closes them if opening fails. */
    static ReliveClient openExisting(ReliveClientConfig config, MetaStore metadata, ObjectStore objects, boolean readOnly)
            throws IOException {
        return openExisting(config, metadata, objects, readOnly, ReadCache.shared(config.readCacheBytes()),
                Boolean.getBoolean("relive.experimental.dropLevel1Bloom"),
                Boolean.getBoolean("relive.experimental.adaptiveTilePrefetch"));
    }

    static ReliveClient openExisting(ReliveClientConfig config, MetaStore metadata, ObjectStore objects, boolean readOnly,
                                     ReadCache cache, boolean dropLevel1Bloom) throws IOException {
        return openExisting(config, metadata, objects, readOnly, cache, dropLevel1Bloom,
                Boolean.getBoolean("relive.experimental.adaptiveTilePrefetch"));
    }

    static ReliveClient openExisting(ReliveClientConfig config, MetaStore metadata, ObjectStore objects, boolean readOnly,
                                     ReadCache cache, boolean dropLevel1Bloom, boolean adaptiveTilePrefetch) throws IOException {
        try {
            var catalog = metadata.catalog(config.index()).orElseThrow(() ->
                    new IOException("Missing index catalog: " + config.index()));
            var client = new ReliveClient(config, metadata, verifyCatalog(config, catalog), catalog.storageId(),
                    objects, readOnly, cache, dropLevel1Bloom, adaptiveTilePrefetch);
            if (!readOnly) client.primeWriters();
            return client;
        } catch (IOException | RuntimeException error) {
            if (objects != null) objects.close();
            metadata.close();
            throw error;
        }
    }

    private ReliveClient(ReliveClientConfig config, MetaStore metadata, Path directory, UUID storageId, ObjectStore objects,
                         boolean readOnly, ReadCache cache, boolean dropLevel1Bloom, boolean adaptiveTilePrefetch) {
        this.config = config;
        this.metadata = metadata;
        this.directory = directory;
        this.storageId = storageId;
        this.layoutLocation = metadata.location();
        this.objects = objects;
        this.readOnly = readOnly;
        this.dropLevel1Bloom = dropLevel1Bloom;
        this.adaptiveTilePrefetch = adaptiveTilePrefetch;
        this.mount = mount(directory);
        // Readers on this host compare the suffix with their own to find writers that share their page cache.
        this.owner = "client-" + clientId + (mount == null ? "" : "@" + mount);
        this.cache = cache;
        LayoutCache.limit(config.reads().layoutCacheBytes());
    }

    /**
     * Prepares one segment per shard before the first append, so that its confirmation wait elapses while the caller
     * readies itself. A failed preparation is not fatal: the first append retries it.
     */
    private void primeWriters() {
        for (var id : config.shards()) {
            try {
                writer(shard(id)).prime();
            } catch (RuntimeException unavailable) {
                // Only an executor that is already shut down; the first append prepares the segment itself.
            }
        }
    }

    /**
     * The running kernel's boot ID and the device number of the superblock holding {@code directory}. Two processes
     * with the same pair share one page cache and file size for the index's files; anonymous device numbers of network
     * file systems are unique within a running kernel.
     */
    static String mount(Path directory) {
        try {
            var boot = Files.readString(Path.of("/proc/sys/kernel/random/boot_id")).strip();
            var device = Files.getAttribute(directory, "unix:dev");
            return boot.isEmpty() ? null : boot + ":" + Long.toHexString(((Number) device).longValue());
        } catch (IOException | UnsupportedOperationException | IllegalArgumentException | ClassCastException unknown) {
            return null;
        }
    }

    /** Whether the segment's writer is another process of this host on this mount's superblock. */
    private boolean sameMount(Layout.Segment segment) {
        return mount != null && config.reads().pageCacheOnSameMount() && segment.owner().endsWith("@" + mount);
    }

    private static void validateRoot(ReliveClientConfig config) throws IOException {
        var root = config.cfsRoot().toRealPath();
        if (!Files.isDirectory(root)) throw new IOException("cfs_root must be an existing directory: " + root);
        ReliveClientConfig.validateMount(root, Files.readString(Path.of("/proc/self/mountinfo")));
    }

    private static Path verifyCatalog(ReliveClientConfig config, IndexCatalog catalog) throws IOException {
        if (!catalog.index().equals(config.index()) || !catalog.shards().equals(config.shards()))
            throw new IOException("Configured routing differs from the index catalog");
        var directory = config.cfsRoot().resolve(catalog.storageId().toString());
        long started = System.nanoTime();
        while (true) {
            try {
                if (!Files.readAttributes(directory, BasicFileAttributes.class, NOFOLLOW_LINKS).isDirectory())
                    throw new IOException("Invalid index storage directory: " + directory);
                return directory;
            } catch (NoSuchFileException missing) {
                if (!awaitVisibility(started, config.fileVisibilityTimeoutMillis()))
                    throw new IOException("Index storage directory is unavailable: " + directory, missing);
            }
        }
    }

    /** Names the index's input once; another input throws {@link Conflict}. */
    public void bind(String binding) throws IOException {
        try {
            metadata.bind(config.index(), binding);
        } catch (MetaStore.BindingConflict conflict) {
            throw new Conflict(conflict.getMessage());
        }
    }

    /**
     * Appends the request's rows, all or nothing within one record that concurrent writes of this client may share, and
     * returns once it is forced. A failed write has an unknown outcome; repeating it with the same values is safe,
     * because a version holds one value.
     */
    public Protocol.Ack write(String shardId, Protocol.Write request) throws IOException {
        if (readOnly) throw new IOException("Index client is read-only");
        Shard shard = shard(shardId);
        Objects.requireNonNull(request, "Missing write");
        // Encoding uses only this request's memory and runs before the writer's queue.
        long started = System.nanoTime();
        var rows = orderedRows(request);
        var encoded = SegmentFormat.rows(rows.values(), config.maxRecordBytes());
        long minTs = rows.values().stream().mapToLong(SortedRun.Row::ts).min().orElseThrow();
        long maxTs = rows.values().stream().mapToLong(SortedRun.Row::ts).max().orElseThrow();
        metrics.encode.record(System.nanoTime() - started);
        // Rows are in key order, so the request's key bounds cost nothing; the writer extends its segment's by them.
        writer(shard).append(encoded, minTs, maxTs, rows.firstKey().key(), rows.lastKey().key());
        metrics.writes.increment();
        metrics.writtenRows.add(request.rows().size());
        return new Protocol.Ack(request.rows().size());
    }

    static TreeMap<SortedRun.Row, SortedRun.Row> orderedRows(Protocol.Write request) {
        var rows = new TreeMap<SortedRun.Row, SortedRun.Row>();
        for (var mutation : request.rows()) {
            var row = new SortedRun.Row(mutation.key(), mutation.ts(), mutation.value());
            var previous = rows.putIfAbsent(row, row);
            if (previous != null && !Objects.equals(previous.value(), row.value()))
                throw new Conflict("One write gives different values for a version");
        }
        return rows;
    }

    /** Validate borrowed clients before starting any asynchronous workers. */
    int writerLimit(String id, ReliveClient first) throws IOException {
        if (closed || readOnly) throw new IOException("No writable client");
        if (!storageId.equals(first.storageId) || !directory.equals(first.directory)
                || !Objects.equals(layoutLocation, first.layoutLocation) || !shard(id).equals(first.shard(id))
                || config.maxRecordBytes() != first.config.maxRecordBytes())
            throw new IllegalArgumentException("Writers must share one index, shard and record limit");
        return config.maxRecordBytes();
    }

    /** The identity is stable for this open client and shard, and excludes host and mount details. */
    public record GroupWait(String writerId, int previousWaitMicros, int maxWaitMicros, int targetRequests) {}

    /**
     * Compare and change the optional wait on an existing writer. Stop admission and drain every write
     * response first, including callers still encoding their requests. Keep admission closed until all
     * participating clients have confirmed. A failure does not roll back changes to other writers.
     */
    public GroupWait switchGroupWait(String shardId, int expectedWaitMicros, int newWaitMicros) throws IOException {
        if (closed || readOnly) throw new IOException("No writable client");
        var writer = writers.get(shard(shardId));
        if (writer == null) throw new IOException("No existing writer for shard");
        int target = writer.switchGroupWait(expectedWaitMicros, newWaitMicros);
        return new GroupWait(clientId + "/" + shardId, expectedWaitMicros, newWaitMicros, target);
    }

    private ShardWriter writer(Shard shard) {
        var existing = writers.get(shard);
        if (existing != null) return existing;
        var layout = layouts(shard);
        var registration = config.reads().adaptive() ? new SegmentWriter.Registration(storageId, shard.index(), shard.id(), owner) : null;
        return writers.computeIfAbsent(shard, ignored -> new ShardWriter(directory, layout, owner, registration,
                config.segmentBytes(), config.segmentRows(), config.maxRecordBytes(), config.prepareTimeoutMillis(),
                IoExecutor.PREPARATION, background, metrics, config.groupCommit()));
    }

    private LayoutReader layouts(Shard shard) {
        return layouts.computeIfAbsent(shard, ignored -> new LayoutReader(metadata, shard, config.publicationAttempts(), IO,
                metrics, new LayoutCache.Scope(layoutLocation, shard.index(), storageId, shard.id()), cache));
    }

    /** Reads a complete layout no older than the index limit, then samples every growing candidate after this call. */
    public void stream(String shardId, Protocol.Read request, ReadSink sink) throws IOException {
        Objects.requireNonNull(request, "Missing read");
        Objects.requireNonNull(sink, "Missing read sink");
        query(shardId, request, sink, false);
    }

    /**
     * Returns the newest version of the key at or below the snapshot, with its stored timestamp.
     * A tombstone has a null value. Returns null only when no version qualifies.
     */
    public Protocol.Entry readVersion(String shardId, String key, long snapshot) throws IOException {
        if (key == null) throw new IllegalArgumentException("Missing point key");
        var point = new Protocol.Scan(key, true, key, true, false, 1);
        var result = new ReadSink() {
            Protocol.Entry version;
            @Override public void begin(long ts, int scans) {}
            @Override public void entry(int scan, Protocol.Entry entry) { version = entry; }
        };
        query(shardId, new Protocol.Read(snapshot, List.of(point)), result, true);
        return result.version;
    }

    private void query(String shardId, Protocol.Read request, ReadSink sink, boolean includeTombstones) throws IOException {
        Shard shard = shard(shardId);
        long started = System.nanoTime();
        metrics.queries.increment();
        var reader = layouts(shard);
        var snapshot = reader.cachedAndHoldSnapshot();
        long laidOut = System.nanoTime();
        metrics.queryLayout.record(laidOut - started);
        metrics.queryLayoutAge.record(Math.max(0, laidOut - snapshot.headStarted));
        try (var sources = new Sources(snapshot, request, started)) {
            metrics.querySelect.record(System.nanoTime() - laidOut);
            if (request.scans().stream().allMatch(Protocol.Scan::point)) {
                sources.loadGrowing();
                points(request, sources, sink, includeTombstones);
            } else {
                sources.load();
                ranges(request, sources, sink);
            }
            sources.check();
        } finally {
            reader.entry().unhold(snapshot);
            long elapsed = System.nanoTime() - started;
            metrics.queryNanos.add(elapsed);
            metrics.queryTotal.record(elapsed);
        }
    }

    private void ranges(Protocol.Read request, Sources sources, ReadSink sink) throws IOException {
        long started = System.nanoTime();
        var positioned = new ArrayList<List<SortedRun.Rows>>();
        for (int i = 0; i < request.scans().size(); i++) positioned.add(sources.rows(i));
        long merging = System.nanoTime();
        metrics.querySst.record(merging - started);
        sink.begin(request.ts(), request.scans().size());
        long[] returned = {0};
        for (int i = 0; i < request.scans().size(); i++) {
            int number = i;
            if (request.scans().get(i).limit() > 0) metrics.scanLimits.add(request.scans().get(i).limit());
            try {
                IndexReads.scan(request.scans().get(i), positioned.get(i), entry -> {
                    // A read past its time limit may meet files reclaimed after its layout was replaced: it stops.
                    if ((++returned[0] & 255) == 0) sources.checkUnchecked();
                    sink.entry(number, entry);
                }, metrics.versionsCompared);
            } catch (java.io.UncheckedIOException expired) {
                throw expired.getCause();
            }
        }
        metrics.rowsReturned.add(returned[0]);
        metrics.queryMerge.record(System.nanoTime() - merging);
    }

    private void points(Protocol.Read request, Sources sources, ReadSink sink, boolean includeTombstones) throws IOException {
        var answers = sources.points();
        long merging = System.nanoTime();
        sources.check();
        sink.begin(request.ts(), answers.size());
        long returned = 0;
        for (int i = 0; i < answers.size(); i++) {
            var row = answers.get(i);
            if (row != null && (includeTombstones || row.value() != null)) {
                sink.entry(i, new Protocol.Entry(row.key(), row.ts(), row.value()));
                returned++;
            }
        }
        metrics.rowsReturned.add(returned);
        metrics.queryMerge.record(System.nanoTime() - merging);
    }

    /** Bounded JVM-wide helper concurrency for parallel cold sealed-segment probes in point waves. */
    private static final java.util.concurrent.Semaphore SEALED_WAVE_HELPERS = new java.util.concurrent.Semaphore(16);

    /**
     * One query's segments and SSTs, pinned in the shared cache for its duration. Every file and descriptor comes from
     * the one layout the query took, and each segment is read only up to the bound this query fixed for it.
     */
    private final class Sources implements AutoCloseable {
        private final Protocol.Read request;
        private final FileIndex fileIndex;
        private final long deadline;
        /** Growing segments shared across scans, and per-scan sealed segments and SSTs in key order. */
        private final List<Layout.Segment> growingSegments = new ArrayList<>();
        private final List<List<Layout.Segment>> sealedSegments = new ArrayList<>();
        private final List<List<Layout.Run>> level0 = new ArrayList<>(), level1 = new ArrayList<>();
        private final Map<UUID, SegmentView> views = new ConcurrentHashMap<>();
        /** Per segment: the end of the prefix this query reads. */
        private final Map<UUID, Long> bounds = new ConcurrentHashMap<>();
        private final List<ReadCache.Pin<?>> pins = new ArrayList<>();
        private final Map<UUID, SortedRun> runs = new ConcurrentHashMap<>();

        Sources(LayoutCache.Snapshot snapshot, Protocol.Read request, long started) {
            this.request = request;
            this.deadline = started + java.util.concurrent.TimeUnit.MILLISECONDS.toNanos(config.reads().queryMaxMillis());
            var files = snapshot.layout.files();
            this.fileIndex = files;
            long ts = request.ts();
            int active = 0, ready = 0, keptReady = 0;
            long now = System.nanoTime();
            for (var segment : files.growing()) {
                if (segment.active()) {
                    active++;
                } else {
                    ready++;
                    if (snapshot.headStarted >= started) {
                        metrics.readySkippedFreshLayout.increment();
                        continue;
                    }
                    if (snapshot.recentlyAbsent(segment.id(), now)) {
                        metrics.readySkippedAbsence.increment();
                        continue;
                    }
                    keptReady++;
                }
                growingSegments.add(segment);
            }
            for (var scan : request.scans()) {
                var sealed = files.sealed(scan, ts);
                sealedSegments.add(sealed);
                level0.add(files.level0(scan, ts));
                level1.add(files.level1(scan, ts));
                metrics.scans.increment();
                metrics.layoutFiles[ClientMetrics.ACTIVE].add(active);
                metrics.layoutFiles[ClientMetrics.READY].add(ready);
                metrics.layoutFiles[ClientMetrics.SEALED].add(files.sealedFiles());
                metrics.layoutFiles[ClientMetrics.LEVEL0].add(files.level0Files());
                metrics.layoutFiles[ClientMetrics.LEVEL1].add(files.level1Files());
                metrics.candidates[ClientMetrics.ACTIVE].add(active);
                metrics.candidates[ClientMetrics.READY].add(keptReady);
                metrics.candidates[ClientMetrics.SEALED].add(sealed.size());
                metrics.candidates[ClientMetrics.LEVEL0].add(level0.get(level0.size() - 1).size());
                metrics.candidates[ClientMetrics.LEVEL1].add(level1.get(level1.size() - 1).size());
            }
        }

        /** Fails a read that ran past query_max_ms: files of its layout may no longer be protected. */
        void check() throws IOException {
            if (System.nanoTime() - deadline > 0)
                throw new IOException("Read exceeded query_max_ms; its layout's retired files are no longer protected, retry it");
        }

        void checkUnchecked() {
            try { check(); }
            catch (IOException expired) { throw new java.io.UncheckedIOException(expired); }
        }

        /**
         * Loads every segment that some scan may need and no other, and fixes each one's bound: a growing segment's
         * readable end found after this call began, a sealed segment's final length.
         */
        void load() throws IOException {
            long started = System.nanoTime();
            var needed = new LinkedHashMap<UUID, Layout.Segment>();
            for (var segment : growingSegments) needed.putIfAbsent(segment.id(), segment);
            for (var scanned : sealedSegments) for (var segment : scanned) needed.putIfAbsent(segment.id(), segment);
            var growing = new ArrayList<CompletableFuture<Void>>();
            var sealedToLoad = new ArrayList<Layout.Segment>();
            Throwable failure = null;
            try {
                for (var segment : needed.values()) {
                    var view = pinSegment(segment);
                    views.put(segment.id(), view);
                    if (segment.ready() || segment.active()) {
                        metrics.accessed[segment.ready() ? ClientMetrics.READY : ClientMetrics.ACTIVE].increment();
                        growing.add(view.refresh().thenAccept(bound -> bounds.put(segment.id(), bound)));
                    } else {
                        metrics.accessed[ClientMetrics.SEALED].increment();
                        bounds.put(segment.id(), segment.length());
                        if (!view.loadedThrough(segment)) sealedToLoad.add(segment);
                    }
                }
            } catch (Throwable submitError) {
                failure = submitError;
            } finally {
                // Wait uninterruptibly for every submitted load so no background read outlives this query's pins.
                failure = joinAll(growing, failure);
                metrics.queryGrowing.record(System.nanoTime() - started);
            }
            // Bound concurrent range-scan sealed loads to 4 at a time to cap transient raw read buffers.
            if (failure == null && !sealedToLoad.isEmpty()) {
                for (int off = 0; off < sealedToLoad.size() && failure == null; off += 4) {
                    try { check(); }
                    catch (IOException expired) { failure = expired; break; }
                    int end = Math.min(sealedToLoad.size(), off + 4);
                    var batch = new ArrayList<CompletableFuture<Void>>(end - off);
                    try {
                        for (int i = off; i < end; i++) {
                            var seg = sealedToLoad.get(i);
                            var view = views.get(seg.id());
                            if (!view.loadedThrough(seg)) batch.add(CompletableFuture.runAsync(() -> {
                                try { view.loadThrough(seg); }
                                catch (IOException error) { throw new java.util.concurrent.CompletionException(error); }
                            }, IO));
                        }
                    } catch (Throwable submitError) {
                        failure = submitError;
                    } finally {
                        failure = joinAll(batch, failure);
                    }
                }
            }
            metrics.querySealed.record(System.nanoTime() - started);
            metrics.segmentNanos.add(System.nanoTime() - started);
            rethrow(failure);
            check();
        }

        /**
         * Loads only growing (ACTIVE/READY) segments for point queries; sealed segments are loaded lazily in
         * {@link #points()} only when no newer version already rules them out by {@code maxTs}.
         */
        void loadGrowing() throws IOException {
            long started = System.nanoTime();
            var growing = new ArrayList<CompletableFuture<Void>>(growingSegments.size());
            Throwable failure = null;
            try {
                for (var segment : growingSegments) {
                    var view = pinSegment(segment);
                    views.put(segment.id(), view);
                    metrics.accessed[segment.ready() ? ClientMetrics.READY : ClientMetrics.ACTIVE].increment();
                    growing.add(view.refresh().thenAccept(bound -> bounds.put(segment.id(), bound)));
                }
            } catch (Throwable submitError) {
                failure = submitError;
            } finally {
                failure = joinAll(growing, failure);
                metrics.queryGrowing.record(System.nanoTime() - started);
                metrics.segmentNanos.add(System.nanoTime() - started);
            }
            rethrow(failure);
            check();
        }

        private SegmentView pinSegment(Layout.Segment segment) throws IOException {
            var pin = pinSegmentDirect(segment);
            synchronized (pins) { pins.add(pin); }
            return pin.get();
        }

        private ReadCache.Pin<SegmentView> pinSegmentDirect(Layout.Segment segment) throws IOException {
            long knownFinal = segment.sealed() ? segment.length() : -1L;
            var pin = cache.pin(segmentCacheKey(storageId, segment.id()), SegmentView.class, () -> new SegmentView(
                    SegmentWriter.path(directory, segment.id()), storageId, segment.id(), sameMount(segment),
                    config.fileVisibilityTimeoutMillis(), IO, metrics.segmentIo, config.reads().adaptive(), knownFinal));
            if (pin.reopened()) pin.get().rebuilding();
            return pin;
        }

        private ReadCache.Pin<SegmentView> pinSegmentIfPresentDirect(Layout.Segment segment) {
            return cache.pinIfPresent(segmentCacheKey(storageId, segment.id()), SegmentView.class);
        }

        /** Drains every future uninterruptibly so no background I/O outlives query pins, restoring any interrupt after. */
        private static Throwable joinAll(List<CompletableFuture<Void>> loads, Throwable failure) {
            boolean interrupted = false;
            for (var load : loads) {
                while (true) {
                    try {
                        load.get();
                        break;
                    } catch (InterruptedException e) {
                        interrupted = true;
                        if (failure == null) failure = new IOException("Interrupted while waiting for storage read", e);
                    } catch (java.util.concurrent.ExecutionException e) {
                        Throwable cause = e.getCause() == null ? e : e.getCause();
                        while (cause instanceof java.util.concurrent.CompletionException && cause.getCause() != null)
                            cause = cause.getCause();
                        if (failure == null) failure = cause;
                        break;
                    } catch (Throwable e) {
                        if (failure == null) failure = e;
                        break;
                    }
                }
            }
            if (interrupted) Thread.currentThread().interrupt();
            return failure;
        }

        private static void rethrow(Throwable failure) throws IOException {
            if (failure == null) return;
            if (failure instanceof IOException io) throw io;
            if (failure instanceof Error err) throw err;
            if (failure instanceof RuntimeException rt) throw rt;
            throw new IOException("Storage read failed", failure);
        }

        /**
         * Point lookups probe growing segments first, then already-cached sealed segments (newest {@code maxTs} first),
         * loading uncached sealed segments in parallel only when {@code best == null || best.ts() <= min(ts, seg.maxTs())}.
         * Using strict {@code >} preserves duplicate-timestamp conflict detection across segments.
         * A batch defers only the final, disjoint L1 candidate; serial order across overlapping L0s is preserved.
         */
        List<SortedRun.Row> points() throws IOException {
            int count = request.scans().size();
            long ts = request.ts();
            var best = new SortedRun.Row[count];
            for (int i = 0; i < count; i++) {
                String key = request.scans().get(i).lower();
                for (var segment : growingSegments) {
                    var row = views.get(segment.id()).newest(key, ts, bounds.get(segment.id()));
                    best[i] = merge(best[i], row);
                }
            }
            // Pass 2: check already-cached sealed segments without issuing storage I/O; release pins before Pass 3/4.
            var accessedSealed = java.util.Collections.synchronizedSet(new java.util.HashSet<UUID>());
            @SuppressWarnings("unchecked")
            List<Layout.Segment>[] coldPerScan = new List[count];
            var pass2Views = new java.util.HashMap<UUID, SegmentView>();
            var pass2Pins = new ArrayList<ReadCache.Pin<SegmentView>>();
            try {
                for (int i = 0; i < count; i++) {
                    var candidates = sealedSegments.get(i);
                    if (candidates.isEmpty()) continue;
                    var ordered = new ArrayList<>(candidates);
                    ordered.sort(Comparator.comparingLong((Layout.Segment s) -> Math.min(ts, s.maxTs())).reversed()
                            .thenComparing(Comparator.comparingLong(Layout.Segment::sealedAt).reversed())
                            .thenComparing(Layout.Segment::id));
                    String key = request.scans().get(i).lower();
                    for (var seg : ordered) {
                        if (best[i] != null && best[i].ts() > Math.min(ts, seg.maxTs())) break;
                        var view = pass2Views.get(seg.id());
                        if (view == null && !pass2Views.containsKey(seg.id())) {
                            var pin = pinSegmentIfPresentDirect(seg);
                            if (pin != null) {
                                pass2Pins.add(pin);
                                view = pin.get();
                            }
                            pass2Views.put(seg.id(), view);
                        }
                        if (view != null && view.loadedThrough(seg)) {
                            if (accessedSealed.add(seg.id())) metrics.accessed[ClientMetrics.SEALED].increment();
                            best[i] = merge(best[i], view.newest(key, ts, seg.length()));
                        } else {
                            if (coldPerScan[i] == null) coldPerScan[i] = new ArrayList<>();
                            coldPerScan[i].add(seg);
                        }
                    }
                }
            } finally {
                for (var pin : pass2Pins) pin.close();
            }
            // Pass 3: probe remaining uncached sealed segments in descending-maxTs geometric waves (1 -> 2 -> 4)
            // with immediate pin release and streaming fallback when the sealed backlog exceeds ReadCache's sealed cap.
            var probedSealed = new java.util.HashSet<UUID>();
            long sealedTotalNanos = 0L;
            boolean ranAnySealedWave = false;
            int waveLimit = 1;
            while (true) {
                var needed = new LinkedHashMap<UUID, Layout.Segment>();
                for (int i = 0; i < count; i++) {
                    if (coldPerScan[i] == null) continue;
                    for (var seg : coldPerScan[i]) {
                        if (probedSealed.contains(seg.id())) continue;
                        if (best[i] != null && best[i].ts() > Math.min(ts, seg.maxTs())) break;
                        needed.putIfAbsent(seg.id(), seg);
                    }
                }
                if (needed.isEmpty()) break;
                ranAnySealedWave = true;
                PointIO.check(deadline);
                var orderedWave = new ArrayList<>(needed.values());
                orderedWave.sort(Comparator.comparingLong((Layout.Segment s) -> Math.min(ts, s.maxTs())).reversed()
                        .thenComparing(Comparator.comparingLong(Layout.Segment::sealedAt).reversed())
                        .thenComparing(Layout.Segment::id));
                int waveSize = Math.min(waveLimit, orderedWave.size());
                var waveSegs = orderedWave.subList(0, waveSize);

                record WaveTarget(Layout.Segment seg, int[] scanIndices, String[] keys) {}
                var waveTargets = new ArrayList<WaveTarget>(waveSize);
                for (var seg : waveSegs) {
                    var idxList = new ArrayList<Integer>();
                    for (int i = 0; i < count; i++) {
                        if (coldPerScan[i] == null) continue;
                        if (best[i] != null && best[i].ts() > Math.min(ts, seg.maxTs())) continue;
                        for (var cand : coldPerScan[i]) {
                            if (cand.id().equals(seg.id())) { idxList.add(i); break; }
                        }
                    }
                    int[] scanIdx = new int[idxList.size()];
                    String[] keys = new String[idxList.size()];
                    for (int k = 0; k < scanIdx.length; k++) {
                        scanIdx[k] = idxList.get(k);
                        keys[k] = request.scans().get(scanIdx[k]).lower();
                    }
                    waveTargets.add(new WaveTarget(seg, scanIdx, keys));
                }

                long waveStart = System.nanoTime();
                var waveResults = new SortedRun.Row[waveTargets.size()][];
                Throwable failure = null;
                if (waveTargets.size() == 1) {
                    try {
                        var t = waveTargets.get(0);
                        waveResults[0] = probeColdSealed(t.seg(), t.keys(), ts, accessedSealed);
                    } catch (Throwable err) {
                        failure = err;
                    }
                } else {
                    var owner = Thread.currentThread();
                    var next = new java.util.concurrent.atomic.AtomicInteger();
                    var waveFailure = new java.util.concurrent.atomic.AtomicReference<Throwable>();
                    Runnable work = () -> {
                        try {
                            while (waveFailure.get() == null) {
                                if (owner.isInterrupted()) {
                                    waveFailure.compareAndSet(null, new IOException("Interrupted during point read"));
                                    break;
                                }
                                int idx = next.getAndIncrement();
                                if (idx >= waveTargets.size()) break;
                                PointIO.check(deadline);
                                var t = waveTargets.get(idx);
                                waveResults[idx] = probeColdSealed(t.seg(), t.keys(), ts, accessedSealed);
                            }
                        } catch (Throwable err) {
                            waveFailure.compareAndSet(null, err);
                        }
                    };
                    var helpers = new CompletableFuture<?>[waveTargets.size() - 1];
                    try {
                        for (int h = 0; h < helpers.length; h++) {
                            if (!SEALED_WAVE_HELPERS.tryAcquire()) break;
                            try {
                                helpers[h] = CompletableFuture.runAsync(work, IO);
                            } catch (java.util.concurrent.RejectedExecutionException rejected) {
                                break;
                            } finally {
                                if (helpers[h] == null) SEALED_WAVE_HELPERS.release();
                            }
                        }
                        work.run();
                    } finally {
                        for (var helper : helpers) {
                            if (helper != null) {
                                try { helper.join(); }
                                catch (Throwable err) { waveFailure.compareAndSet(null, err); }
                                finally { SEALED_WAVE_HELPERS.release(); }
                            }
                        }
                    }
                    failure = waveFailure.get();
                }
                long waveElapsed = System.nanoTime() - waveStart;
                sealedTotalNanos += waveElapsed;
                rethrow(failure);
                PointIO.check(deadline);
                for (int w = 0; w < waveTargets.size(); w++) {
                    var t = waveTargets.get(w);
                    var rows = waveResults[w];
                    if (rows == null) throw new IOException("Incomplete sealed-segment wave probe");
                    probedSealed.add(t.seg().id());
                    for (int k = 0; k < t.scanIndices().length; k++) {
                        int scanIdx = t.scanIndices()[k];
                        best[scanIdx] = merge(best[scanIdx], rows[k]);
                    }
                }
                waveLimit = Math.min(4, waveLimit * 2);
            }
            if (ranAnySealedWave) {
                metrics.querySealed.record(sealedTotalNanos);
                metrics.segmentNanos.add(sealedTotalNanos);
            } else {
                metrics.querySealed.record(0);
            }
            // Pass 4: probe L0/L1 SSTs (existing short-circuit & optional batched L1 resolution).
            long sstStarted = System.nanoTime();
            var answers = new ArrayList<SortedRun.Row>(count);
            boolean batch = batchPoints && count > 1 && level0.stream().allMatch(List::isEmpty)
                    && level1.stream().filter(files -> !files.isEmpty()).limit(2).count() == 2;
            var files = batch ? new LinkedHashMap<SortedRun, SortedRun.Points>() : null;
            var pending = batch ? new SortedRun.Points[count] : null;
            for (int i = 0; i < count; i++) {
                if (batch) PointIO.check(deadline);
                answers.add(pointSst(i, best[i], files, pending));
            }
            if (batch) {
                SortedRun.resolve(files.values(), deadline);
                for (int i = 0; i < count; i++) {
                    if (pending[i] == null) continue;
                    var row = pending[i].result(request.scans().get(i).lower());
                    answers.set(i, merge(answers.get(i), row));
                }
                PointIO.check(deadline);
            }
            metrics.querySst.record(System.nanoTime() - sstStarted);
            return answers;
        }

        private SortedRun.Row[] probeColdSealed(Layout.Segment seg, String[] keys, long ts,
                                                java.util.Set<UUID> accessedSealed) throws IOException {
            if (accessedSealed.add(seg.id())) metrics.accessed[ClientMetrics.SEALED].increment();
            // Branch A: already present in ReadCache (e.g., cached while ACTIVE or loaded concurrently) — load in place
            // so the shared SegmentView learns finalLength and truncates any unforced suffix.
            var existing = pinSegmentIfPresentDirect(seg);
            if (existing != null) {
                try (existing) {
                    var view = existing.get();
                    if (!view.loadedThrough(seg)) view.loadThrough(seg);
                    return probeSegmentView(view, keys, ts, seg.length());
                }
            }
            // Branch B: cache-eligible newest sealed segment within ReadCache's sealed budget cap.
            long estBytes = FileIndex.estimatedSealedBytes(seg);
            if (fileIndex.isSealedCacheEligible(seg, cache.sealedBudget()) && cache.tryReserveSealedLoad(estBytes)) {
                try {
                    try (var pin = pinSegmentDirect(seg)) {
                        var view = pin.get();
                        if (!view.loadedThrough(seg)) view.loadThrough(seg);
                        return probeSegmentView(view, keys, ts, seg.length());
                    }
                } finally {
                    cache.releaseSealedLoad(estBytes);
                }
            }
            // Branch C: uncached streaming scan — avoids ReadCache thrashing & SegmentPointIndex CPU burn on backlogs.
            return SealedPointScanner.scan(SegmentWriter.path(directory, seg.id()), storageId, seg,
                    config.fileVisibilityTimeoutMillis(), metrics.segmentIo, config.reads().adaptive(),
                    keys, ts, deadline);
        }

        private static SortedRun.Row[] probeSegmentView(SegmentView view, String[] keys, long ts, long bound) {
            var out = new SortedRun.Row[keys.length];
            for (int k = 0; k < keys.length; k++) out[k] = view.newest(keys[k], ts, bound);
            return out;
        }

        private SortedRun.Row merge(SortedRun.Row best, SortedRun.Row row) throws IOException {
            if (row == null) return best;
            var newest = IndexReads.newest(best, row);
            metrics.versionsCompared.increment();
            return newest;
        }

        private SortedRun.Row pointSst(int number, SortedRun.Row best, Map<SortedRun, SortedRun.Points> files,
                                       SortedRun.Points[] pending) throws IOException {
            var scan = request.scans().get(number);
            long ts = request.ts();
            var candidates = new ArrayList<>(level0.get(number));
            candidates.addAll(level1.get(number));
            candidates.sort(Comparator.comparingLong((Layout.Run run) -> Math.min(ts, run.maxTs())).reversed());
            for (var ref : candidates) {
                // Versions are unique, so a file whose newest possible version is older cannot change the answer.
                if (best != null && best.ts() >= Math.min(ts, ref.maxTs())) break;
                var opening = (files != null || openingPoints) && ref.level() == 1 ? new SortedRun.Opening() : null;
                var run = run(ref, opening);
                var file = files == null ? null : files.computeIfAbsent(run, r -> r.new Points(ts, opening));
                if (!run.mayContain(scan.lower())) {
                    metrics.bloomNegatives[kind(ref)].increment();
                    continue;
                }
                metrics.searched[kind(ref)].increment();
                if (file != null) {
                    var hot = file.resident(scan.lower());
                    if (hot != null) return merge(best, hot);
                    file.add(scan.lower());
                    pending[number] = file;
                    break;
                }
                best = merge(best, run.visible(scan, ts, opening).next());
            }
            return best;
        }

        /**
         * Each source's visible rows for one scan. Level-1 runs do not overlap, so they are read one after another and
         * a run is opened only when the scan reaches it; the level-0 cursors and the first level-1 cursor are
         * positioned concurrently.
         */
        List<SortedRun.Rows> rows(int number) throws IOException {
            var scan = request.scans().get(number);
            long ts = request.ts();
            var rows = new ArrayList<SortedRun.Rows>();
            for (var segment : growingSegments) rows.add(views.get(segment.id()).visible(scan, ts, bounds.get(segment.id())));
            for (var segment : sealedSegments.get(number)) rows.add(views.get(segment.id()).visible(scan, ts, bounds.get(segment.id())));
            var level0 = this.level0.get(number);
            var level1 = new ArrayList<>(this.level1.get(number));
            if (scan.descending()) java.util.Collections.reverse(level1);
            var first = new ArrayList<>(level0);
            if (!level1.isEmpty()) first.add(level1.get(0));
            var cursors = new ArrayList<CompletableFuture<SortedRun.Rows>>();
            for (var ref : first) cursors.add(CompletableFuture.supplyAsync(() -> {
                try { return cursor(ref, scan, ts); }
                catch (IOException failure) { throw new java.util.concurrent.CompletionException(failure); }
            }, IO));
            IOException failure = null;
            var positioned = new ArrayList<SortedRun.Rows>();
            // Wait for every cursor, so no background read outlives this query's pins.
            for (var cursor : cursors) {
                try { positioned.add(Futures.join(cursor)); }
                catch (IOException error) { if (failure == null) failure = error; }
            }
            if (failure != null) throw failure;
            rows.addAll(positioned.subList(0, level0.size()));
            if (!level1.isEmpty()) rows.add(new Consecutive(level1, positioned.get(level0.size()), scan, ts));
            return rows;
        }

        private SortedRun.Rows cursor(Layout.Run ref, Protocol.Scan scan, long ts) throws IOException {
            var opening = openingPoints && ref.level() == 1 && scan.point() ? new SortedRun.Opening() : null;
            var run = run(ref, opening);
            if (scan.point() && !run.mayContain(scan.lower())) {
                metrics.bloomNegatives[kind(ref)].increment();
                return () -> null;
            }
            metrics.searched[kind(ref)].increment();
            return run.visible(scan, ts, opening);
        }

        /** Nonoverlapping runs in scan order, each opened when the previous one is exhausted. */
        private final class Consecutive implements SortedRun.Rows {
            private final List<Layout.Run> runs;
            private final Protocol.Scan scan;
            private final long ts;
            private SortedRun.Rows current;
            private int next = 1;

            Consecutive(List<Layout.Run> runs, SortedRun.Rows first, Protocol.Scan scan, long ts) {
                this.runs = runs;
                this.current = first;
                this.scan = scan;
                this.ts = ts;
            }

            @Override public SortedRun.Row next() throws IOException {
                while (true) {
                    var row = current.next();
                    if (row != null || next >= runs.size()) return row;
                    current = cursor(runs.get(next++), scan, ts);
                }
            }
        }

        SortedRun run(Layout.Run ref, SortedRun.Opening opening) throws IOException {
            var run = runs.get(ref.id());
            if (run == null) {
                check();
                run = open(ref, opening);
                runs.put(ref.id(), run);
                metrics.accessed[kind(ref)].increment();
            }
            return run;
        }

        private SortedRun open(Layout.Run ref, SortedRun.Opening opening) throws IOException {
            var pin = cache.pin(runCacheKey(storageId, ref.id(), ref.level()), SortedRun.class, () -> openRun(ref, opening));
            synchronized (pins) { pins.add(pin); }
            return ref.level() == 1 ? pin.get().forReader(objects) : pin.get();
        }

        @Override public void close() {
            synchronized (pins) { pins.forEach(ReadCache.Pin::close); }
        }
    }

    private static int kind(Layout.Run ref) { return ref.level() == 0 ? ClientMetrics.LEVEL0 : ClientMetrics.LEVEL1; }

    private record CacheKey(UUID storage, Object file) {}
    private record RunKey(UUID file, int level) {}

    static Object segmentCacheKey(UUID storageId, UUID segmentId) {
        return new CacheKey(storageId, segmentId);
    }

    static Object runCacheKey(UUID storageId, UUID runId, int level) {
        return new CacheKey(storageId, new RunKey(runId, level));
    }

    /** A published SST is complete before its reference; a lookup or cached length on this host may still lag briefly. */
    private SortedRun openRun(Layout.Run ref, SortedRun.Opening opening) throws IOException {
        metrics.runOpens.increment();
        long started = System.nanoTime();
        RunInput input;
        while (true) {
            try {
                input = ref.level() == 0
                        ? new RunInput(new SortedRun.FileInput(runPath(ref.id()), ref.bytes(), metrics.level0Io), metrics.level0Sst, null)
                        : new RunInput(objects().open(objectName(ref.id()), ref.bytes()), metrics.level1Sst, metrics.level1Io);
                input.size();
                break;
            } catch (NoSuchFileException | java.io.EOFException unavailable) {
                if (!awaitVisibility(started, config.fileVisibilityTimeoutMillis()))
                    throw new IOException("Published SST is unavailable: " + ref.id(), unavailable);
            }
        }
        boolean retainBloom = !(dropLevel1Bloom && ref.level() == 1);
        boolean tilePrefetch = adaptiveTilePrefetch && ref.level() == 1;
        var run = new SortedRun(input, cache, runCacheKey(storageId, ref.id(), ref.level()),
                config.readAheadBytes(), opening, ref.tailBytes(), retainBloom, tilePrefetch);
        // Before publication through ReadCache. Even a tail overlapping data was read for the directory.
        input.opening = false;
        try {
            run.verifyDirectory(ref);
            return run;
        } catch (IOException mismatch) {
            run.close();
            throw mismatch;
        }
    }

    /** Retains only the opener's counters. FileInput counts its own channel reads. */
    private static final class RunInput implements SortedRun.Input {
        private final SortedRun.Input input;
        private final ClientMetrics.SstTimings timings;
        private final CfsIo objectIo;
        private boolean opening = true;

        RunInput(SortedRun.Input input, ClientMetrics.SstTimings timings, CfsIo objectIo) {
            this.input = input;
            this.timings = timings;
            this.objectIo = objectIo;
            if (objectIo != null) objectIo.opening();
        }

        private RunInput(RunInput source, SortedRun.Input view) {
            input = view;
            timings = source.timings;
            objectIo = source.objectIo;
            opening = false;
        }

        @Override public SortedRun.Input forReader(ObjectStore objects) throws IOException {
            var view = input.forReader(objects);
            return view == input ? this : new RunInput(this, view);
        }

        @Override public long size() throws IOException {
            boolean completed = false;
            long started = System.nanoTime();
            try {
                long size = input.size();
                completed = true;
                return size;
            } finally {
                timings.size.record(System.nanoTime() - started, completed);
            }
        }

        @Override public ByteBuffer read(int length, long offset) throws IOException {
            if (objectIo != null) objectIo.pread();
            ByteBuffer bytes = null;
            long started = System.nanoTime();
            try {
                bytes = input.read(length, offset);
                return bytes;
            } finally {
                long nanos = System.nanoTime() - started;
                int returned = bytes == null ? -1 : bytes.remaining();
                if (objectIo != null && bytes != null) objectIo.read(returned);
                timings.read(opening, nanos, length, returned);
            }
        }

        @Override public void close() throws IOException { input.close(); }
    }

    private ObjectStore objects() throws IOException {
        if (objects == null) throw new IOException("This index holds level-1 SSTs but no object_store is configured");
        return objects;
    }

    private Path runPath(UUID id) { return directory.resolve(id + ".sst"); }

    static String objectName(UUID storageId, UUID id) { return storageId + "/" + id + ".sst"; }

    private String objectName(UUID id) { return objectName(storageId, id); }

    private Shard shard(String id) {
        if (id == null || java.util.Collections.binarySearch(config.shards(), id) < 0)
            throw new IllegalArgumentException("Unknown shard: " + id);
        return new Shard(config.index(), id);
    }

    private static boolean awaitVisibility(long started, int timeoutMillis) throws IOException {
        long remaining = TimeUnit.MILLISECONDS.toNanos(timeoutMillis) - (System.nanoTime() - started);
        if (remaining <= 0) return false;
        try {
            Thread.sleep(Math.min(50, Math.max(1, TimeUnit.NANOSECONDS.toMillis(remaining))));
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted while waiting for index storage", interrupted);
        }
        return true;
    }

    /** Seals this client's segments; segments that cannot be sealed stay active and readable. */
    @Override public void close() {
        if (closed) return;
        closed = true;
        writers.values().forEach(writer -> writer.close(CLOSE_TIMEOUT_MILLIS));
        background.shutdown();
        layouts.values().forEach(LayoutReader::close);
        metadata.close();
        if (objects != null) objects.close();
    }
}
