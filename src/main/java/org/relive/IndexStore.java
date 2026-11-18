package org.relive;

import org.relive.Protocol.Write;
import org.relive.Protocol.Entry;
import org.relive.Protocol.Ack;
import org.relive.Protocol.Read;

import java.io.EOFException;
import java.io.IOException;
import java.io.BufferedInputStream;
import java.io.DataInputStream;
import java.nio.ByteBuffer;
import java.nio.channels.Channels;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Objects;
import java.util.Comparator;
import java.util.HashSet;
import java.util.UUID;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;

import static java.nio.file.StandardOpenOption.CREATE;
import static java.nio.file.StandardOpenOption.READ;
import static java.nio.file.StandardOpenOption.WRITE;

/** Ordered KV with a shared NFS journal and level zero, and immutable object-storage level one. */
public final class IndexStore implements AutoCloseable {
    private static final byte[] MAGIC = "RELVJE\r\n".getBytes(StandardCharsets.US_ASCII);
    private static final int SEAL = 0x57524954, LAYOUT_SEAL = 0x4c41594f;
    private static final long LOCK_TIMEOUT_NANOS = 5_000_000_000L;
    private static final Map<Path, PublicationLock> LOCAL_LOCKS = new ConcurrentHashMap<>();
    private final PublicationLock localLock;
    /**
     * Guards this handle's in-memory view (memory, frozen, layout, position). Every publication-lock holder also
     * holds it, except the writer during its journal I/O; readers whose observed journal length is already replayed
     * take only this lock.
     */
    private final ReentrantLock state = new ReentrantLock();
    /** During the writer's journal I/O, the end of its own unacknowledged frames; otherwise zero. Guarded by state. */
    private long appending;
    private final FileChannel lockFile;
    private final FileChannel journal;
    private final Metadata metadata;
    private final Path directory;
    private final ObjectStorage levelOne;
    private final long memoryLimit;
    private final SortedRun.BlockCache blockCache;
    private final java.util.concurrent.atomic.AtomicLong readArrivals = new java.util.concurrent.atomic.AtomicLong();
    private final ReentrantLock journalObservation = new ReentrantLock(true);
    private long observedReads, observedLength;
    // Local admission counters only; never source versions or persisted positions.
    private long refreshedReads;
    // Frozen maps are immutable; reads copy only visible in-memory candidates under the publication lock.
    private NavigableMap<SortedRun.Row, SortedRun.Row> memory = new TreeMap<>();
    // Open immutable files with their block directories and Bloom filters, keyed by file name.
    // shortcut: one descriptor per live file, unbounded; add an LRU before inventories near the fd limit.
    private final Map<String, SortedRun> open = new ConcurrentHashMap<>();
    // Guarded by the publication lock.
    private long memoryCharge, logicalBytes, supersededCompactionReadBytes, supersededCompactionWriteBytes;
    // Full Memtables waiting for the background flusher, oldest first; replaced, never mutated.
    private volatile List<Frozen> frozen = List.of();
    private final Object frozenChanged = new Object();
    private volatile long stallNanos;
    private Layout layout = Layout.empty();
    private long position = MAGIC.length;
    private volatile boolean closed;
    private final java.util.concurrent.atomic.AtomicReference<Throwable> failure = new java.util.concurrent.atomic.AtomicReference<>();
    private final ConcurrentLinkedQueue<Pending> queue = new ConcurrentLinkedQueue<>();
    private final ExecutorService writer = daemon("relive-writer"), flusher = daemon("relive-flusher");
    /** Writes wait for the flusher once this many full Memtables are queued. */
    private static final int MAX_FROZEN = 2;
    /** Level-0 file counts that allow, and that force, a merge into level 1. */
    private static final int MIN_LEVEL_ZERO = 4, MAX_LEVEL_ZERO = 8;
    private final java.util.concurrent.ScheduledExecutorService compactor = Executors.newSingleThreadScheduledExecutor(task -> {
        var thread = new Thread(task, "relive-compactor");
        thread.setDaemon(true);
        return thread;
    });
    /** Key ranges merged concurrently per compaction; one serial merge waits on COS range reads. */
    static final int SUBCOMPACTIONS = 4;
    private final ExecutorService subcompactors = Executors.newFixedThreadPool(SUBCOMPACTIONS, task -> {
        var thread = new Thread(task, "relive-subcompactor");
        thread.setDaemon(true);
        return thread;
    });
    private final java.util.concurrent.atomic.AtomicBoolean compacting = new java.util.concurrent.atomic.AtomicBoolean();
    private volatile boolean flushing;
    /** Target length of a level-1 file; package-visible so tests can force splits. */
    long levelOneBytes = 256L << 20;

    private static ExecutorService daemon(String name) {
        return Executors.newSingleThreadExecutor(task -> {
            var thread = new Thread(task, name);
            thread.setDaemon(true);
            return thread;
        });
    }

    /** A full Memtable covering journal bytes [start, end), with counters at its end. */
    private record Frozen(NavigableMap<SortedRun.Row, SortedRun.Row> rows,
                          long start, long end, long logicalBytes, long charge) {}
    private record Pending(Write write, int bytes, CompletableFuture<Ack> result) {
        Pending(Write write) {
            this(write, Protocol.JSON.toJson(write).getBytes(StandardCharsets.UTF_8).length, new CompletableFuture<>());
        }
    }

    private static long logicalBytes(Write write) {
        long bytes = 0;
        for (var row : write.rows()) bytes += Protocol.JSON.toJson(row).getBytes(StandardCharsets.UTF_8).length;
        return bytes;
    }
    /** One group's frames are written with one call; larger queues become several groups. */
    // Rows are conflict-checked under the lock; Bloom false positives read CFS/COS blocks, so the hold grows with rows.
    private static final int GROUP_BYTES = 8 << 20;
    public static final class Conflict extends IllegalArgumentException {
        public Conflict(String message) { super(message); }
    }

    public IndexStore(StorageConfig config) throws IOException {
        this(config.cfsDirectory(), Long.getLong("relive.memtable.bytes", 4L * 1024 * 1024), storage(config));
    }

    private static ObjectStorage storage(StorageConfig config) throws IOException {
        config.validateCfs();
        return new ObjectStorage(config);
    }

    IndexStore(Path directory, long memoryLimit, ObjectStorage levelOne) throws IOException {
        this.memoryLimit = memoryLimit;
        this.levelOne = Objects.requireNonNull(levelOne);
        Path path = directory.toAbsolutePath().normalize();
        this.directory = path;
        FileChannel opened = null, openedLock = null;
        Metadata openedMetadata = null;
        PublicationLock processLock = null;
        try {
            blockCache = new SortedRun.BlockCache(Long.parseLong(System.getProperty(
                    "relive.block.cache.bytes", Long.toString(8L << 20))));
            if (memoryLimit < 1024 || memoryLimit > 256L * 1024 * 1024)
                throw new IllegalArgumentException("Memtable charge limit must be 1 KiB..256 MiB");
            try {
                Files.createDirectory(path);
            } catch (FileAlreadyExistsException exists) {
                if (!Files.isDirectory(path)) throw exists;
            }
            forceDirectory(path.getParent());
            localLock = processLock = LOCAL_LOCKS.computeIfAbsent(path.toRealPath(), key -> new PublicationLock());
            lockFile = openedLock = FileChannel.open(path.resolve("publish.lock"), CREATE, WRITE);
            metadata = openedMetadata = new Metadata(path);
            try (Guard ignored = lock()) {
                bindStorage();
                if (!Files.exists(path.resolve("journal.end"))) {
                    if (Files.exists(path.resolve("journal")) || Files.exists(path.resolve("layout")))
                        throw new IOException("Existing state has no journal end; use a fresh state directory and object prefix");
                    metadata.saveJournalEnd(MAGIC.length);
                }
                long end = metadata.journalEnd();
                journal = opened = end == MAGIC.length
                        ? FileChannel.open(path.resolve("journal"), CREATE, READ, WRITE)
                        : FileChannel.open(path.resolve("journal"), READ, WRITE);
                if (end == MAGIC.length && journal.size() < MAGIC.length) {
                    writeFully(ByteBuffer.wrap(MAGIC), 0);
                    journal.force(true);
                }
                metadata.force();
                if (!Arrays.equals(readFully(MAGIC.length, 0).array(), MAGIC))
                    throw new IOException("Invalid Relive journal header");
                refresh(true);
                maybeCompact();
            }
            compactor.scheduleWithFixedDelay(this::resumeMaintenance, 5, 5, TimeUnit.SECONDS);
        } catch (IOException | RuntimeException error) {
            writer.shutdownNow();
            flusher.shutdownNow();
            compactor.shutdownNow();
            subcompactors.shutdownNow();
            if (processLock != null) processLock.lock();
            try {
                for (var resource : new AutoCloseable[]{opened, openedLock, openedMetadata, levelOne}) {
                    if (resource != null) try { resource.close(); } catch (Exception close) { error.addSuppressed(close); }
                }
            } finally {
                if (processLock != null) processLock.unlock();
            }
            throw error;
        }
    }

    /** A shared directory must never silently reopen against a different object namespace. */
    private void bindStorage() throws IOException {
        Path binding = directory.resolve("storage");
        if (Files.exists(binding)) {
            if (Files.size(binding) > 16384 || !Files.readString(binding).equals(levelOne.identity()))
                throw new IOException("Object storage does not match this CFS directory");
            return;
        }
        if (Files.exists(directory.resolve("journal")) || Files.exists(directory.resolve("layout")))
            throw new IOException("Existing state has no cloud storage identity; use a fresh CFS directory and object prefix");
        Path temporary = directory.resolve(UUID.randomUUID() + ".storage");
        try (var channel = FileChannel.open(temporary, java.nio.file.StandardOpenOption.CREATE_NEW, WRITE)) {
            ByteBuffer bytes = StandardCharsets.UTF_8.encode(levelOne.identity());
            while (bytes.hasRemaining()) channel.write(bytes);
            channel.force(true);
        }
        Files.move(temporary, binding, java.nio.file.StandardCopyOption.ATOMIC_MOVE);
        metadata.force();
    }

    /** Acknowledges only after the shared journal is forced and every row is queryable. */
    public CompletableFuture<Ack> writeAsync(Write write) {
        if (write == null) throw new IllegalArgumentException("Missing write");
        var pending = new Pending(write);
        queue.add(pending);
        try {
            writer.execute(this::drain);
        } catch (RejectedExecutionException stopped) {
            queue.remove(pending);
            pending.result().completeExceptionally(unavailable());
        }
        return pending.result();
    }

    /** Writes everything queued so far as one group: one journal write and one fsync. */
    private void drain() {
        if (queue.isEmpty()) return;
        long started = System.nanoTime();
        synchronized (frozenChanged) {
            try {
                while (frozen.size() >= MAX_FROZEN && failure.get() == null && !closed) frozenChanged.wait(100);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
        }
        stallNanos += System.nanoTime() - started;
        var batch = new ArrayList<Pending>();
        var first = queue.poll();
        if (first == null) return;
        batch.add(first);
        try (Guard ignored = lock()) {
            refresh();
            long bytes = first.bytes();
            // Include arrivals during lock/refresh wait without delaying for future requests.
            for (Pending next; (next = queue.peek()) != null && bytes + next.bytes() <= GROUP_BYTES; ) {
                batch.add(queue.poll());
                bytes += next.bytes();
            }
            append(batch);
        } catch (Throwable error) {
            if (!(error instanceof RuntimeException)) fail(error);
            for (var pending : batch) pending.result().completeExceptionally(error);
        }
        if (!queue.isEmpty()) writer.execute(this::drain);
    }

    private void append(List<Pending> batch) throws IOException {
        var accepted = new ArrayList<Pending>();
        var writes = new ArrayList<Write>();
        var grouped = new TreeMap<SortedRun.Row, SortedRun.Row>();
        var frames = new java.io.ByteArrayOutputStream();
        for (var pending : batch) {
            if (pending.bytes() > Protocol.MAX_BYTES) {
                pending.result().completeExceptionally(new IllegalArgumentException("Write exceeds 8 MiB"));
                continue;
            }
            var added = new TreeMap<SortedRun.Row, SortedRun.Row>();
            try {
                for (var mutation : pending.write().rows()) {
                    var row = new SortedRun.Row(mutation.key(), mutation.ts(), mutation.value());
                    var previous = added.get(row);
                    if (previous == null) previous = grouped.get(row);
                    if (previous == null) previous = exact(row);
                    if (previous != null) {
                        if (!Objects.equals(previous.value(), row.value()))
                            throw new Conflict("Key/timestamp already has a different value");
                    } else added.put(row, row);
                }
            } catch (Conflict conflict) {
                pending.result().completeExceptionally(conflict);
                continue;
            }
            if (!added.isEmpty()) {
                var write = new Write(added.values().stream()
                        .map(row -> new Protocol.Mutation(row.key(), row.ts(), row.value())).toList());
                byte[] payload = Protocol.JSON.toJson(write).getBytes(StandardCharsets.UTF_8);
                frames.writeBytes(frame(payload, digest(payload), SEAL));
                writes.add(write);
                grouped.putAll(added);
            }
            accepted.add(pending);
        }
        if (!writes.isEmpty()) {
            byte[] bytes = frames.toByteArray();
            // Holding the shared file lock, only this group can extend the journal; readers may proceed meanwhile.
            appending = position + bytes.length;
            state.unlock();
            try {
                writeFully(ByteBuffer.wrap(bytes), position);
                journal.force(true);
                metadata.saveJournalEnd(position + bytes.length);
            } finally {
                state.lock();
                appending = 0;
            }
            for (var write : writes) apply(write);
            position += bytes.length;
        }
        for (var pending : accepted) pending.result().complete(new Ack(pending.write().rows().size()));
        if (memoryCharge >= memoryLimit) {
            freeze();
            flusher.execute(this::flushFrozen);
        }
    }

    /** Immutable versions also make identical resubmission safe without a separate commit identity. */
    private SortedRun.Row exact(SortedRun.Row key) throws IOException {
        var found = memory.get(key);
        if (found != null) return found;
        for (var full : frozen) {
            found = full.rows().get(key);
            if (found != null) return found;
        }
        var scan = new Protocol.Scan(key.key(), true, key.key(), true, false, 1);
        for (var descriptor : layout.runs()) if (descriptor.overlaps(scan)) {
            var run = open(descriptor);
            if (!run.mayContainVersion(key.ts()) || !run.mayContain(key.key())) continue;
            found = run.visible(scan, key.ts()).next();
            if (found != null && found.ts() == key.ts()) return found;
        }
        return null;
    }

    public interface ReadSink {
        void begin(long ts, int scans);
        void entry(int scan, Entry entry);
    }

    public void stream(Read request, ReadSink sink) throws IOException {
        if (request == null) throw new IllegalArgumentException("Missing read");
        long arrival = readArrivals.updateAndGet(Math::incrementExact);
        long observed = observeJournal(arrival);
        var runs = new ArrayList<SortedRun>();
        var unopened = new ArrayList<Layout.Run>();
        var snapshots = new ArrayList<List<SortedRun.Row>>();
        try {
            try (Guard guard = readLock(arrival, observed)) {
                if (guard.publication && arrival > refreshedReads) {
                    // Later arrivals must inspect the journal again, even while this refresh is running.
                    long admitted = readArrivals.get();
                    refresh();
                    refreshedReads = admitted;
                }
                for (var scan : request.scans()) {
                    var rows = new ArrayList<SortedRun.Row>();
                    snapshot(memory, scan, request.ts(), rows);
                    for (var full : frozen) snapshot(full.rows(), scan, request.ts(), rows);
                    rows.sort(scan.descending() ? Comparator.reverseOrder() : Comparator.naturalOrder());
                    snapshots.add(rows);
                }
                for (var descriptor : layout.runs()) {
                    if (!request.scans().stream().anyMatch(descriptor::overlaps)) continue;
                    var run = open.get(descriptor.name());
                    if (run == null) unopened.add(descriptor);
                    else {
                        if (!run.retain()) throw new IOException("Sorted file closed during selection");
                        runs.add(run);
                    }
                }
            }
            // Published inputs remain retained, including snapshot files not yet opened here.
            for (var descriptor : unopened) {
                var run = openRun(descriptor);
                runs.add(run);
                // Cache admission is optional; it must not wait behind another publication.
                if (localLock.tryLock()) {
                    try {
                        if (!closed && layout.runs().contains(descriptor) && !open.containsKey(descriptor.name())) {
                            if (!run.retain()) throw new IOException("New sorted file is closed");
                            open.put(descriptor.name(), run);
                        }
                    } finally { localLock.unlock(); }
                }
            }
            sink.begin(request.ts(), request.scans().size());
            for (int i = 0; i < request.scans().size(); i++) {
                final int number = i;
                scan(request.scans().get(i), request.ts(), snapshots.get(i), runs, entry -> sink.entry(number, entry));
            }
        } catch (IOException error) {
            fail(error);
            throw error;
        } finally { SortedRun.closeAll(runs); }
    }

    /** Only reads already admitted when GETATTR starts may share its result, never later arrivals. */
    private long observeJournal(long arrival) throws IOException {
        journalObservation.lock();
        try {
            if (arrival > observedReads) {
                long admitted = readArrivals.get();
                long length = journal.size();
                observedLength = length;
                observedReads = admitted;
            }
            return observedLength;
        } finally { journalObservation.unlock(); }
    }

    /** Capture at most one visible candidate per key from this Memtable, skipping the rest of its history. */
    private static void snapshot(NavigableMap<SortedRun.Row, SortedRun.Row> map, Protocol.Scan scan,
                                 long ts, List<SortedRun.Row> rows) {
        SortedRun.Row current = scan.lower() == null ? (map.isEmpty() ? null : map.firstKey())
                : scan.lowerInclusive() ? map.ceilingKey(new SortedRun.Row(scan.lower(), Long.MAX_VALUE, null))
                : map.higherKey(new SortedRun.Row(scan.lower(), 0, null));
        while (current != null) {
            String key = current.key();
            if (scan.upper() != null && (key.compareTo(scan.upper()) > 0 || key.equals(scan.upper()) && !scan.upperInclusive())) break;
            var candidate = map.ceilingKey(new SortedRun.Row(key, ts, null));
            if (candidate != null && candidate.key().equals(key)) rows.add(candidate);
            current = map.higherKey(new SortedRun.Row(key, 0, null));
        }
    }

    private void scan(Protocol.Scan scan, long ts, List<SortedRun.Row> memoryRows, List<SortedRun> runs,
                      java.util.function.Consumer<Entry> sink) throws IOException {
        var sources = new ArrayList<SortedRun.Rows>();
        var iterator = memoryRows.iterator();
        sources.add(() -> iterator.hasNext() ? iterator.next() : null);
        for (var run : runs) if (!point(scan) || run.mayContain(scan.lower())) sources.add(run.visible(scan, ts));
        var merged = SortedRun.merge(sources, scan.descending());
        SortedRun.Row pending = merged.next();
        long found = 0;
        while (pending != null && (scan.limit() == 0 || found < scan.limit())) {
            String key = pending.key();
            SortedRun.Row best = pending;
            do {
                if (pending.ts() > best.ts()) best = pending;
                pending = merged.next();
            } while (pending != null && pending.key().equals(key));
            if (best.value() != null) {
                sink.accept(new Entry(best.key(), best.ts(), best.value()));
                found++;
            }
        }
    }

    private static boolean point(Protocol.Scan scan) {
        return scan.lower() != null && scan.lower().equals(scan.upper()) && scan.lowerInclusive() && scan.upperInclusive();
    }

    /** The shared open file, unpinned: enough for its Bloom filter, which stays valid after it closes. */
    private SortedRun open(Layout.Run descriptor) throws IOException {
        var run = open.get(descriptor.name());
        if (run == null) {
            var opened = openRun(descriptor);
            run = open.putIfAbsent(descriptor.name(), opened);
            if (run != null) opened.close();
            else run = opened;
        }
        return run;
    }

    private SortedRun openRun(Layout.Run descriptor) throws IOException {
        return descriptor.level() == 0 ? new SortedRun(directory.resolve(descriptor.name()), blockCache)
                : new SortedRun(levelOne.open(descriptor.name(), descriptor.bytes()), blockCache);
    }

    private List<SortedRun> openRuns(List<Layout.Run> descriptors) throws IOException {
        List<SortedRun> result = new ArrayList<>();
        try {
            for (var descriptor : descriptors) result.add(openRun(descriptor));
            return result;
        } catch (IOException error) {
            try { SortedRun.closeAll(result); } catch (IOException close) { error.addSuppressed(close); }
            throw error;
        }
    }

    public Protocol.BindingInfo bind(Protocol.Binding request) throws IOException {
        if (request == null) throw new IllegalArgumentException("Missing binding");
        try (Guard ignored = lock()) {
            refresh();
            Path path = directory.resolve("binding");
            Protocol.BindingInfo stored;
            if (Files.exists(path)) {
                if (Files.size(path) > 16384) throw new IOException("Invalid binding size");
                try {
                    stored = Protocol.JSON.fromJson(Files.readString(path), Protocol.BindingInfo.class);
                    if (stored == null || stored.identity() == null || stored.binding() == null)
                        throw new IOException("Invalid stored binding");
                    UUID.fromString(stored.identity());
                } catch (RuntimeException error) { throw new IOException("Invalid stored binding", error); }
                if (!request.binding().equals(stored.binding())) throw new Conflict("Index belongs to another input");
            } else {
                if (position != MAGIC.length) throw new Conflict("Cannot bind an existing unbound index");
                stored = new Protocol.BindingInfo(request.binding(), UUID.randomUUID().toString(), directory.toString());
                Path temporary = directory.resolve(UUID.randomUUID() + ".binding");
                try (var channel = FileChannel.open(temporary, java.nio.file.StandardOpenOption.CREATE_NEW, WRITE)) {
                    ByteBuffer bytes = ByteBuffer.wrap(Protocol.JSON.toJson(stored).getBytes(StandardCharsets.UTF_8));
                    while (bytes.hasRemaining()) channel.write(bytes);
                    channel.force(true);
                }
                Files.move(temporary, path, java.nio.file.StandardCopyOption.ATOMIC_MOVE);
                metadata.force();
            }
            return new Protocol.BindingInfo(stored.binding(), stored.identity(), directory.toString());
        } catch (IOException error) { fail(error); throw error; }
    }

    String storageLocation() { return directory + "\n" + levelOne.identity(); }

    public record Stats(long logicalMutationBytes, long walBytes, long flushBytes,
                        long compactionReadBytes, long compactionWriteBytes, long memoryCharge,
                        long memoryLimit, int runCount,
                        int frozenMemtables, long writeStallMillis, ObjectStorage.Io objectStorage,
                        int levelZeroRuns, long levelZeroBytes, long levelOneBytes,
                        long compactionEligibleBytes, boolean backgroundFlushing, boolean backgroundCompacting,
                        Map<String, Long> blockCache,
                        long supersededCompactionReadBytes, long supersededCompactionWriteBytes) {}

    public Stats stats() throws IOException {
        try (Guard ignored = lock()) {
            refresh();
            return statistics();
        } catch (IOException error) { fail(error); throw error; }
    }

    private Stats statistics() throws IOException {
        long charge = memoryCharge + frozen.stream().mapToLong(Frozen::charge).sum();
        int zeroRuns = 0;
        long zeroBytes = 0, oneBytes = 0;
        for (var run : layout.runs()) {
            if (run.level() == 0) { zeroRuns++; zeroBytes += run.bytes(); }
            else oneBytes += run.bytes();
        }
        return new Stats(logicalBytes, journal.size() - MAGIC.length, layout.flushBytes(),
                layout.compactionReadBytes(), layout.compactionWriteBytes(), charge, memoryLimit,
                layout.runs().size(), frozen.size(), stallNanos / 1_000_000, levelOne.io(),
                zeroRuns, zeroBytes, oneBytes, pick().stream().mapToLong(Layout.Run::bytes).sum(),
                flushing, compacting.get(), blockCache.stats(),
                supersededCompactionReadBytes, supersededCompactionWriteBytes);
    }

    public Stats flush() throws IOException {
        try (Guard ignored = lock()) {
            refresh(true);
            flushMemory();
            return statistics();
        } catch (IOException error) { fail(error); throw error; }
    }

    /** Under the lock: freezes the Memtable and flushes every frozen one in order, without the flusher. */
    private void flushMemory() throws IOException {
        freeze();
        while (!frozen.isEmpty()) {
            var oldest = frozen.get(0);
            String name = UUID.randomUUID() + ".sst";
            install(oldest, name, write(oldest, name));
        }
        synchronized (frozenChanged) { frozenChanged.notifyAll(); }
    }

    /** Under the lock: queues the current Memtable for flushing and starts an empty one. */
    private void freeze() {
        if (memory.isEmpty()) return;
        var queued = frozen;
        long start = queued.isEmpty() ? layout.position() : queued.get(queued.size() - 1).end();
        var all = new ArrayList<>(queued);
        all.add(new Frozen(memory, start, position, logicalBytes, memoryCharge));
        frozen = List.copyOf(all);
        memory = new TreeMap<>();
        memoryCharge = 0;
    }

    private Layout.Run write(Frozen full, String name) throws IOException {
        var rows = full.rows().values().iterator();
        long count = full.rows().size();
        var descriptor = SortedRun.write(directory.resolve(name), () -> rows.hasNext() ? rows.next() : null, count, 0);
        metadata.force();
        return descriptor;
    }

    /** Under the lock: publishes the file if {@code full} is still the next checkpoint, else discards it. */
    private void install(Frozen full, String name, Layout.Run descriptor) throws IOException {
        if (frozen.isEmpty() || frozen.get(0) != full || layout.position() != full.start()) {
            // A flush by this or another handle already covers these journal bytes.
            Files.delete(directory.resolve(name));
            metadata.force();
            return;
        }
        long written = Files.size(directory.resolve(name));
        var runs = new ArrayList<>(layout.runs());
        runs.add(descriptor);
        var replacement = new Layout(layout.generation() + 1, full.end(), full.logicalBytes(),
                layout.flushBytes() + written, layout.compactionReadBytes(), layout.compactionWriteBytes(), runs);
        frozen = List.copyOf(frozen.subList(1, frozen.size()));
        publish(replacement);
        maybeCompact();
    }

    /** Background: writes the oldest frozen Memtable outside the lock, then installs it under the lock. */
    private void flushFrozen() {
        flushing = true;
        try {
            while (!closed && failure.get() == null && !frozen.isEmpty()) {
                var oldest = frozen.get(0);
                String name = UUID.randomUUID() + ".sst";
                var descriptor = write(oldest, name);
                // Open the new L0 file (directory, Bloom) before the lock; writers' conflict checks need it next.
                var warmed = openRun(descriptor);
                try (Guard ignored = maintenanceLock()) {
                    refreshMetadata();
                    install(oldest, name, descriptor);
                    if (layout.runs().contains(descriptor) && open.putIfAbsent(name, warmed) == null) warmed = null;
                } finally {
                    if (warmed != null) warmed.close();
                }
                synchronized (frozenChanged) { frozenChanged.notifyAll(); }
            }
        } catch (IOException | RuntimeException error) {
            fail(error);
            synchronized (frozenChanged) { frozenChanged.notifyAll(); }
        } finally { flushing = false; }
    }

    /** Merges every sorted file into level 1. */
    public Stats compact() throws IOException {
        try {
            return compact(true);
        } catch (IOException error) { fail(error); throw error; }
    }

    /**
     * Picks level-0 files and the level-1 files their range overlaps once level 0 has at least
     * {@link #MIN_LEVEL_ZERO} files holding a tenth of level 1's bytes, or {@link #MAX_LEVEL_ZERO}
     * files; this bounds rewriting to about ten times the flushed bytes while keeping level 0 short.
     */
    private List<Layout.Run> pick() {
        var levelZero = layout.runs().stream().filter(run -> run.level() == 0).toList();
        long zeroBytes = levelZero.stream().mapToLong(Layout.Run::bytes).sum();
        long oneBytes = layout.runs().stream().filter(run -> run.level() == 1).mapToLong(Layout.Run::bytes).sum();
        if (levelZero.size() < MIN_LEVEL_ZERO || zeroBytes * 10 < oneBytes && levelZero.size() < MAX_LEVEL_ZERO) return List.of();
        var selected = new ArrayList<>(levelZero);
        for (var run : layout.runs())
            if (run.level() == 1 && levelZero.stream().anyMatch(zero -> !zero.disjoint(run))) selected.add(run);
        return selected;
    }

    /** Under the lock: starts one background compaction if the policy has work and none is running. */
    private void maybeCompact() {
        if (!closed && failure.get() == null && !pick().isEmpty() && compacting.compareAndSet(false, true)) compactor.execute(() -> {
            try {
                do compact(false); while (!closed && failure.get() == null && !pickNow().isEmpty());
            } catch (IOException | RuntimeException error) {
                fail(error);
            } finally {
                compacting.set(false);
            }
        });
    }

    /** Durable work must be rediscovered even if its publisher died before waking a worker. */
    private void resumeMaintenance() {
        if (closed || failure.get() != null) return;
        try (Guard ignored = lock()) {
            long end = refreshMetadata();
            if (frozen.size() < MAX_FROZEN) replay(end, true);
            maybeCompact();
        } catch (IOException | RuntimeException error) {
            fail(error);
        }
    }

    private List<Layout.Run> pickNow() throws IOException {
        try (Guard ignored = maintenanceLock()) {
            refreshMetadata();
            return pick();
        }
    }

    /**
     * Merges immutable inputs into level-1 files outside the publication lock, then validates their
     * membership before replacing them. A compaction that lost a race discards its outputs.
     */
    private Stats compact(boolean all) throws IOException {
        final List<Layout.Run> selected;
        final List<SortedRun> inputs;
        try (Guard ignored = all ? lock() : maintenanceLock()) {
            if (all) refresh(true); else refreshMetadata();
            selected = all ? layout.runs() : pick();
            if (all ? selected.size() < 2 : selected.isEmpty()) return statistics();
        }
        // Retired published files remain available to readers selected by other NFS clients.
        inputs = openRuns(selected);
        var outputs = new ArrayList<Layout.Run>();
        long output = 0, read;
        try {
            long rows = inputs.stream().mapToLong(SortedRun::count).sum();
            long bytes = selected.stream().mapToLong(Layout.Run::bytes).sum();
            // Estimate each output's Bloom size from the average input row length.
            long keys = Math.min(rows, levelOneBytes / Math.max(1, bytes / Math.max(1, rows)) + 1);
            outputs.addAll(mergeRanges(selected, inputs, keys));
            for (var descriptor : outputs) output += descriptor.bytes();
            read = inputs.stream().mapToLong(input -> input.bytesRead.get()).sum();
        } catch (IOException | RuntimeException error) {
            try { SortedRun.closeAll(inputs); } catch (IOException close) { error.addSuppressed(close); }
            throw error;
        }
        SortedRun.closeAll(inputs);
        // Open outputs (HEAD, directory, Bloom) before the lock; writers' conflict checks need them right after publication.
        var warmed = new ArrayList<>(openRuns(outputs));
        final boolean accepted;
        final Stats stats;
        try (Guard ignored = all ? lock() : maintenanceLock()) {
            if (all) refresh(true); else refreshMetadata();
            accepted = layout.runs().containsAll(selected);
            var runs = new ArrayList<>(layout.runs());
            if (accepted) {
                runs.removeAll(selected);
                runs.addAll(outputs);
                var replacement = new Layout(layout.generation() + 1, layout.position(), layout.logicalBytes(), layout.flushBytes(), layout.compactionReadBytes() + read,
                        layout.compactionWriteBytes() + output, runs);
                publish(replacement);
                for (int i = 0; i < outputs.size(); i++)
                    if (open.putIfAbsent(outputs.get(i).name(), warmed.get(i)) == null) warmed.set(i, null);
            } else {
                // Losing work is instance telemetry; publishing it would block foreground operations again.
                supersededCompactionReadBytes += read;
                supersededCompactionWriteBytes += output;
            }
            stats = statistics();
        } finally {
            SortedRun.closeAll(warmed.stream().filter(Objects::nonNull).toList());
        }
        // shortcut: retain published files until all instances stop; online GC needs cross-host reader protection.
        if (!accepted) for (var unused : outputs) levelOne.delete(unused.name());
        return stats;
    }

    /**
     * Splits the merge at the selected level-1 files' lower bounds. Each range holds whole keys and at most
     * one level-1 input, so outputs stay disjoint and keep every version. Returns outputs in key order.
     */
    private List<Layout.Run> mergeRanges(List<Layout.Run> selected, List<SortedRun> inputs, long keys) throws IOException {
        var levelOneInputs = new ArrayList<Integer>();
        for (int i = 0; i < selected.size(); i++) if (selected.get(i).level() == 1) levelOneInputs.add(i);
        levelOneInputs.sort(Comparator.comparing(i -> selected.get(i).bounds().lower()));
        var failed = new java.util.concurrent.atomic.AtomicReference<Throwable>();
        var tasks = new ArrayList<java.util.concurrent.Future<List<Layout.Run>>>();
        int ranges = Math.max(1, levelOneInputs.size());
        for (int range = 0; range < ranges; range++) {
            String lower = range == 0 ? null : selected.get(levelOneInputs.get(range)).bounds().lower();
            String upper = range + 1 < ranges ? selected.get(levelOneInputs.get(range + 1)).bounds().lower() : null;
            int own = levelOneInputs.isEmpty() ? -1 : levelOneInputs.get(range);
            tasks.add(subcompactors.submit(() -> {
                try {
                    var sources = new ArrayList<SortedRun.Rows>();
                    for (int i = 0; i < inputs.size(); i++)
                        if (selected.get(i).level() == 0) sources.add(inputs.get(i).range(lower, upper));
                        else if (i == own) sources.add(inputs.get(i).all());
                    var merged = new SortedRun.Peeking(SortedRun.merge(sources, false));
                    var written = new ArrayList<Layout.Run>();
                    while (merged.peek() != null) {
                        if (failed.get() != null || closed) throw new IOException("Compaction stopped");
                        written.add(writeLevelOne(merged, keys));
                    }
                    return written;
                } catch (Throwable error) {
                    failed.compareAndSet(null, error);
                    throw error;
                }
            }));
        }
        var result = new ArrayList<Layout.Run>();
        for (var task : tasks) {
            try {
                result.addAll(task.get());
            } catch (ExecutionException ignored) {
                // The first failure is recorded in failed; later ranges may only report "stopped".
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                failed.compareAndSet(null, interrupted);
                break;
            }
        }
        Throwable error = failed.get();
        if (error instanceof IOException io) throw io;
        if (error instanceof RuntimeException runtime) throw runtime;
        if (error != null) throw new IOException("Compaction failed", error);
        return result;
    }

    private Layout.Run writeLevelOne(SortedRun.Peeking rows, long keys) throws IOException {
        Path staging = directory.resolve(UUID.randomUUID() + ".sst");
        var descriptor = SortedRun.write(staging, rows, keys, 1, levelOneBytes);
        levelOne.upload(descriptor.name(), staging);
        Files.delete(staging);
        metadata.force();
        return descriptor;
    }

    private void refresh() throws IOException { refresh(false); }

    /**
     * Every layout replacement appends a journal marker, so an unchanged journal length means
     * nothing to replay or reload. Writers of a new layout pass {@code reload} to start from the
     * saved layout even if its marker was lost in a crash.
     */
    private void refresh(boolean reload) throws IOException {
        if (!reload && journal.size() == position) return;
        replay(refreshMetadata(), false);
    }

    /** Publication needs the current inventory, not a replay that could flush more data under the lock. */
    private long refreshMetadata() throws IOException {
        long end = metadata.journalEnd();
        long length = journal.size();
        if (length < end || end < position) throw new IOException("Published journal bytes are missing; refusing recovery");
        Layout current = metadata.layout();
        if (current.generation() < layout.generation() || current.position() < layout.position())
            throw new IOException("Layout moved backwards");
        if (current.position() > end) throw new IOException("Layout is ahead of the published journal");
        // A predecessor may have stopped after rename but before syncing the directory.
        metadata.force();
        if (length > end) {
            // Only the unpublished suffix can belong to an interrupted writer. Never repair acknowledged bytes.
            journal.truncate(end);
            journal.force(true);
        }
        if (current.position() != layout.position()) {
            refreshedReads = 0; // A metadata-only refresh can drop a previously replayed journal tail.
            memory = new TreeMap<>();
            memoryCharge = 0;
            frozen = List.of(); // another handle's flush covers or will replay these bytes
            position = current.position();
            logicalBytes = current.logicalBytes();
        }
        setLayout(current);
        if (end < position) throw new IOException("Journal shrank; refusing stale cached state");
        return end;
    }

    private void replay(long end, boolean background) throws IOException {
        if (end == position) return;
        journal.force(true);
        // Batch NFS reads while the publication lock pins the tail; the store owns this channel.
        var input = new DataInputStream(new BufferedInputStream(Channels.newInputStream(journal.position(position)),
                (int) Math.min(64 * 1024, end - position)));
        while (position < end) {
            if (end - position < 4) throw new EOFException("Incomplete journal frame; retained for diagnosis");
            int payloadLength = input.readInt();
            if (payloadLength < 1 || payloadLength > Protocol.MAX_BYTES) throw new IOException("Invalid journal frame length");
            long frameSize = 4L + payloadLength + 32 + 4;
            if (end - position < frameSize)
                throw new EOFException("Incomplete journal frame; retained for diagnosis");
            byte[] payload = new byte[payloadLength];
            byte[] checksum = new byte[32];
            input.readFully(payload);
            input.readFully(checksum);
            int seal = input.readInt();
            if (seal != SEAL && seal != LAYOUT_SEAL || !MessageDigest.isEqual(checksum, digest(payload)))
                throw new IOException("Journal integrity check failed");
            if (seal == LAYOUT_SEAL) {
                long generation;
                try { generation = Long.parseLong(new String(payload, StandardCharsets.US_ASCII)); }
                catch (NumberFormatException invalid) { throw new IOException("Invalid layout marker", invalid); }
                if (generation < 1 || generation > layout.generation()) throw new IOException("Layout marker is ahead of the layout");
                position += frameSize;
                continue;
            }
            Write write;
            try { write = Protocol.decode(new String(payload, StandardCharsets.UTF_8), Write.class); }
            catch (RuntimeException invalid) { throw new IOException("Invalid journal write", invalid); }
            apply(write);
            position += frameSize;
            if (memoryCharge >= memoryLimit) {
                if (background) {
                    freeze();
                    flusher.execute(this::flushFrozen);
                    return;
                }
                flushMemory();
            }
        }
    }

    /** Drops this handle's reference to files the new layout no longer names. */
    private void setLayout(Layout replacement) throws IOException {
        layout = replacement;
        var live = new HashSet<String>();
        for (var run : layout.runs()) live.add(run.name());
        for (var iterator = open.entrySet().iterator(); iterator.hasNext(); ) {
            var entry = iterator.next();
            if (!live.contains(entry.getKey())) { iterator.remove(); entry.getValue().close(); }
        }
    }

    private void apply(Write write) {
        for (var mutation : write.rows()) {
            var row = new SortedRun.Row(mutation.key(), mutation.ts(), mutation.value());
            var previous = memory.put(row, row);
            if (previous != null) throw new IllegalArgumentException("Duplicate journal version");
            memoryCharge += row.charge();
        }
        logicalBytes += logicalBytes(write);
    }

    private void fail(Throwable error) {
        if (error instanceof LockUnavailable) return;
        if (failure.compareAndSet(null, error)) {
            System.err.println("Relive storage failed at " + directory + ":");
            error.printStackTrace(System.err);
        }
    }

    private IOException unavailable() {
        return new IOException("Store is closed or failed; reopen after diagnosis", failure.get());
    }

    /** No shared state has been accessed when lock acquisition times out or is interrupted. */
    private static final class LockUnavailable extends IOException {
        LockUnavailable(String message) { super(message); }
        LockUnavailable(String message, InterruptedException cause) { super(message, cause); }
    }

    private static final class PublicationLock extends ReentrantLock {
        PublicationLock() { super(true); }
        volatile long operationStarted;
        String ownerSnapshot() {
            Thread owner = getOwner();
            if (owner == null) return "released before sampling";
            long started = operationStarted;
            var stack = Arrays.stream(owner.getStackTrace())
                    .filter(frame -> frame.getClassName().startsWith("org.relive."))
                    .limit(12).toList();
            String duration = started > 0 && owner == getOwner() && started == operationStarted
                    ? Long.toString((System.nanoTime() - started) / 1_000_000) : "unknown";
            return owner.getName() + " " + owner.getState() + " operation_hold_ms=" + duration + " " + stack;
        }
    }

    /** Wait for this publication opportunity without repeating file writes or object uploads. */
    private Guard maintenanceLock() throws IOException {
        while (true) {
            try { return lock(); }
            catch (LockUnavailable busy) {
                if (Thread.currentThread().isInterrupted() || closed) throw busy;
            }
        }
    }

    private Guard lock() throws IOException {
        return lock(0);
    }

    private Guard lock(long readArrival) throws IOException {
        if (closed || failure.get() != null) throw unavailable();
        long deadline = System.nanoTime() + LOCK_TIMEOUT_NANOS;
        try {
            if (!localLock.tryLock(LOCK_TIMEOUT_NANOS, TimeUnit.NANOSECONDS))
                throw new LockUnavailable("Publication lock timed out after 5 seconds; local owner snapshot: "
                        + localLock.ownerSnapshot());
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new LockUnavailable("Interrupted waiting for local publication lock", interrupted);
        }
        try {
            localLock.operationStarted = System.nanoTime();
            // A holder of the lock may have failed or closed this handle while we waited.
            if (closed || failure.get() != null) throw unavailable();
            if (readArrival > 0 && readArrival <= refreshedReads) return new Guard(null, true);
            return acquireFileLock(deadline);
        } catch (IOException | RuntimeException error) {
            localLock.operationStarted = 0;
            localLock.unlock();
            throw error;
        }
    }

    private Guard acquireFileLock(long deadline) throws IOException {
        while (true) {
            try {
                FileLock acquired = lockFile.tryLock();
                if (acquired != null) return new Guard(acquired, true);
            } catch (OverlappingFileLockException busyInThisJvm) {
                // Another store handle in this JVM holds the same OS lock.
            }
            if (System.nanoTime() >= deadline)
                throw new LockUnavailable("Publication lock timed out after 5 seconds; shared file lock unavailable");
            try {
                Thread.sleep(2);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new LockUnavailable("Interrupted waiting for publication lock", interrupted);
            }
        }
    }

    /**
     * State only when the observed journal length is within what this handle has replayed, or within its writer's
     * own in-flight frames: then every acknowledged write the read must see is already in memory or published files.
     */
    private Guard readLock(long arrival, long observed) throws IOException {
        if (closed || failure.get() != null) throw unavailable();
        try {
            if (!state.tryLock(LOCK_TIMEOUT_NANOS, TimeUnit.NANOSECONDS))
                throw new LockUnavailable("Read state lock timed out after 5 seconds");
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new LockUnavailable("Interrupted waiting for read state", interrupted);
        }
        if (!closed && failure.get() == null && observed <= Math.max(position, appending)) return new Guard(null, false);
        state.unlock();
        return lock(arrival);
    }

    private final class Guard implements AutoCloseable {
        private final FileLock fileLock;
        final boolean publication;
        /** A publication guard also takes the state lock; a read-only guard holds just the state lock. */
        Guard(FileLock fileLock, boolean publication) {
            this.fileLock = fileLock;
            this.publication = publication;
            if (publication) state.lock();
        }
        @Override public void close() throws IOException {
            try {
                if (fileLock != null) fileLock.release();
            } finally {
                state.unlock();
                if (publication) {
                    localLock.operationStarted = 0;
                    localLock.unlock();
                }
            }
        }
    }

    private ByteBuffer readFully(int size, long offset) throws IOException {
        ByteBuffer bytes = ByteBuffer.allocate(size);
        while (bytes.hasRemaining()) {
            int read = journal.read(bytes, offset + bytes.position());
            if (read < 0) throw new EOFException("Incomplete journal");
        }
        return bytes.flip();
    }

    private static byte[] frame(byte[] payload, byte[] digest, int seal) {
        return ByteBuffer.allocate(4 + payload.length + 32 + 4).putInt(payload.length).put(payload).put(digest).putInt(seal).array();
    }

    /** Saves a replacement layout, then appends a marker so other handles notice it from the journal length alone. */
    private void publish(Layout replacement) throws IOException {
        metadata.saveLayout(replacement);
        byte[] payload = Long.toString(replacement.generation()).getBytes(StandardCharsets.US_ASCII);
        byte[] marker = frame(payload, digest(payload), LAYOUT_SEAL);
        long at = journal.size();
        writeFully(ByteBuffer.wrap(marker), at);
        journal.force(true);
        metadata.saveJournalEnd(at + marker.length);
        // This handle already installed the replacement; skip its marker on the next refresh.
        if (position == at) position = at + marker.length;
        setLayout(replacement);
    }

    private void writeFully(ByteBuffer bytes, long offset) throws IOException {
        while (bytes.hasRemaining()) journal.write(bytes, offset + bytes.position());
    }

    private static byte[] digest(byte[] bytes) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(bytes);
        } catch (NoSuchAlgorithmException impossible) {
            throw new AssertionError(impossible);
        }
    }

    private static void forceDirectory(Path directory) throws IOException {
        try (var channel = FileChannel.open(directory, READ)) {
            channel.force(true);
        }
    }

    @Override
    public void close() throws IOException {
        closed = true;
        synchronized (frozenChanged) { frozenChanged.notifyAll(); }
        for (var executor : List.of(writer, flusher, compactor, subcompactors)) {
            executor.shutdown();
            try {
                if (!executor.awaitTermination(LOCK_TIMEOUT_NANOS, TimeUnit.NANOSECONDS)) executor.shutdownNow();
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
        }
        for (Pending pending; (pending = queue.poll()) != null; )
            pending.result().completeExceptionally(new IOException("Store is closed; write outcome is unknown"));
        // Closing another descriptor can release this JVM's POSIX locks on the same file.
        localLock.lock();
        state.lock();
        try {
            try {
                journal.close();
            } finally {
                try { metadata.close(); }
                finally {
                    try { SortedRun.closeAll(List.copyOf(open.values())); }
                    finally { try { lockFile.close(); } finally { levelOne.close(); } }
                }
            }
        } finally {
            blockCache.clear();
            state.unlock();
            localLock.unlock();
        }
    }
}
