package org.relive;

import org.relive.Protocol.Write;
import org.relive.Protocol.Entry;
import org.relive.Protocol.Ack;
import org.relive.Protocol.Read;
import org.relive.Protocol.Results;

import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.NoSuchFileException;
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

/** Local shared-disk ordered KV prototype; every process can append versioned writes. */
public final class IndexStore implements AutoCloseable {
    private static final byte[] MAGIC = "RELVKV\r\n".getBytes(StandardCharsets.US_ASCII);
    private static final int SEAL = 0x57524954, LAYOUT_SEAL = 0x4c41594f;
    private static final long LOCK_TIMEOUT_NANOS = 5_000_000_000L;
    private static final Map<Path, ReentrantLock> LOCAL_LOCKS = new ConcurrentHashMap<>();
    private final ReentrantLock localLock;
    private final FileChannel lockFile;
    private final FileChannel journal;
    private final Path directory;
    // Level-1 files; the only files compaction rewrites, so this directory may be mounted on cheaper storage.
    private final Path levelOne;
    private final long memoryLimit;
    // Frozen maps are immutable; reads copy only visible in-memory candidates under the publication lock.
    private NavigableMap<SortedRun.Row, SortedRun.Row> memory = new TreeMap<>();
    // Open immutable files with their block directories and Bloom filters, keyed by file name.
    // shortcut: one descriptor per live file, unbounded; add an LRU before inventories near the fd limit.
    private final Map<String, SortedRun> open = new ConcurrentHashMap<>();
    // Guarded by the publication lock.
    private long memoryCharge, logicalBytes;
    // Full Memtables waiting for the background flusher, oldest first; replaced, never mutated.
    private volatile List<Frozen> frozen = List.of();
    private final Object frozenChanged = new Object();
    private volatile long stallNanos;
    private Layout layout = Layout.empty();
    private long position = MAGIC.length;
    private volatile boolean closed, failed;
    private final ConcurrentLinkedQueue<Pending> queue = new ConcurrentLinkedQueue<>();
    private final ExecutorService writer = daemon("relive-writer"), flusher = daemon("relive-flusher");
    /** Writes wait for the flusher once this many full Memtables are queued. */
    private static final int MAX_FROZEN = 2;
    /** Level-0 file counts that allow, and that force, a merge into level 1. */
    private static final int MIN_LEVEL_ZERO = 4, MAX_LEVEL_ZERO = 8;
    private final ExecutorService compactor = daemon("relive-compactor");
    private final java.util.concurrent.atomic.AtomicBoolean compacting = new java.util.concurrent.atomic.AtomicBoolean();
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
    private record Pending(Write write, byte[] payload, CompletableFuture<Ack> result) {
        Pending(Write write) {
            this(write, Protocol.JSON.toJson(write).getBytes(StandardCharsets.UTF_8), new CompletableFuture<>());
        }
    }

    private static long logicalBytes(Write write) {
        long bytes = 0;
        for (var row : write.rows()) bytes += Protocol.JSON.toJson(row).getBytes(StandardCharsets.UTF_8).length;
        return bytes;
    }
    /** One group's frames are written with one call; larger queues become several groups. */
    private static final int GROUP_BYTES = 64 << 20;
    public static final class Conflict extends IllegalArgumentException {
        public Conflict(String message) { super(message); }
    }

    public IndexStore(Path directory) throws IOException {
        this(directory, Long.getLong("relive.memtable.bytes", 4L * 1024 * 1024));
    }

    public IndexStore(Path directory, long memoryLimit) throws IOException {
        if (memoryLimit < 1024 || memoryLimit > 256L * 1024 * 1024)
            throw new IllegalArgumentException("Memtable charge limit must be 1 KiB..256 MiB");
        this.memoryLimit = memoryLimit;
        Path path = directory.toAbsolutePath();
        this.directory = path;
        levelOne = path.resolve("level1");
        for (Path created : List.of(path, levelOne)) {
            try {
                Files.createDirectory(created);
            } catch (FileAlreadyExistsException exists) {
                if (!Files.isDirectory(created)) throw exists;
            }
            forceDirectory(created.getParent());
        }
        localLock = LOCAL_LOCKS.computeIfAbsent(path.toRealPath(), key -> new ReentrantLock());
        lockFile = FileChannel.open(path.resolve("publish.lock"), CREATE, WRITE);
        FileChannel opened = null;
        try (Guard ignored = lock()) {
            opened = FileChannel.open(path.resolve("journal"), CREATE, READ, WRITE);
            journal = opened;
            if (journal.size() == 0) {
                writeFully(ByteBuffer.wrap(MAGIC), 0);
                journal.force(true);
            }
            forceDirectory(path);
            if (!Arrays.equals(readFully(MAGIC.length, 0).array(), MAGIC))
                throw new IOException("Invalid Relive journal header");
            refresh(true);
        } catch (IOException | RuntimeException error) {
            writer.shutdownNow();
            flusher.shutdownNow();
            compactor.shutdownNow();
            localLock.lock();
            try {
                if (opened != null) opened.close();
                lockFile.close();
            } finally {
                localLock.unlock();
            }
            throw error;
        }
    }

    public Ack write(Write write) throws IOException { return result(writeAsync(write)); }

    /** Acknowledges only after the shared journal is forced and every row is queryable. */
    public CompletableFuture<Ack> writeAsync(Write write) {
        if (write == null) throw new IllegalArgumentException("Missing write");
        var pending = new Pending(write);
        queue.add(pending);
        try {
            writer.execute(this::drain);
        } catch (RejectedExecutionException stopped) {
            queue.remove(pending);
            pending.result().completeExceptionally(new IOException("Store is closed or failed; reopen after diagnosis"));
        }
        return pending.result();
    }

    private static Ack result(CompletableFuture<Ack> pending) throws IOException {
        try {
            return pending.get();
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted waiting for a write; its outcome is unknown", interrupted);
        } catch (ExecutionException failure) {
            if (failure.getCause() instanceof IOException io) throw io;
            if (failure.getCause() instanceof RuntimeException runtime) throw runtime;
            throw new IOException(failure.getCause());
        }
    }

    /** Writes everything queued so far as one group: one journal write and one fsync. */
    private void drain() {
        if (queue.isEmpty()) return;
        long started = System.nanoTime();
        synchronized (frozenChanged) {
            try {
                while (frozen.size() >= MAX_FROZEN && !failed && !closed) frozenChanged.wait(100);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
        }
        stallNanos += System.nanoTime() - started;
        var batch = new ArrayList<Pending>();
        long bytes = 0;
        // This thread is the only consumer, so the peeked write is the one polled.
        for (Pending next; (next = queue.peek()) != null && (batch.isEmpty() || bytes + next.payload().length <= GROUP_BYTES); ) {
            batch.add(queue.poll());
            bytes += next.payload().length;
        }
        if (batch.isEmpty()) return;
        try (Guard ignored = lock()) {
            refresh();
            append(batch);
        } catch (Throwable error) {
            if (!(error instanceof RuntimeException)) failed = true;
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
            if (pending.payload().length > Protocol.MAX_BYTES) {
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
            writeFully(ByteBuffer.wrap(bytes), position);
            journal.force(true);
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
            if (!run.mayContain(key.key())) continue;
            found = run.visible(scan, key.ts()).next();
            if (found != null && found.ts() == key.ts()) return found;
        }
        return null;
    }

    public interface ReadSink {
        void begin(long ts, int scans);
        void entry(int scan, Entry entry);
    }

    public Results read(Read request) throws IOException {
        var lists = new ArrayList<List<Entry>>();
        long[] bytes = {4096};
        stream(request, new ReadSink() {
            public void begin(long ts, int count) {
                for (int i = 0; i < count; i++) lists.add(new ArrayList<>());
            }
            public void entry(int scan, Entry entry) {
                bytes[0] += entry.key().length() + entry.value().length() + 128;
                if (bytes[0] > Protocol.MAX_BYTES)
                    throw new IllegalArgumentException("Read result exceeds 8 MiB; use streaming reads");
                lists.get(scan).add(entry);
            }
        });
        return new Results(request.ts(), lists.stream().map(List::copyOf).toList());
    }

    public void stream(Read request, ReadSink sink) throws IOException {
        if (request == null) throw new IllegalArgumentException("Missing read");
        var runs = new ArrayList<SortedRun>();
        var snapshots = new ArrayList<List<SortedRun.Row>>();
        try {
            try (Guard ignored = lock()) {
                refresh();
                for (var scan : request.scans()) {
                    var rows = new ArrayList<SortedRun.Row>();
                    snapshot(memory, scan, request.ts(), rows);
                    for (var full : frozen) snapshot(full.rows(), scan, request.ts(), rows);
                    rows.sort(scan.descending() ? Comparator.reverseOrder() : Comparator.naturalOrder());
                    snapshots.add(rows);
                }
                for (var descriptor : layout.runs()) {
                    boolean needed = request.scans().stream().anyMatch(descriptor::overlaps);
                    if (needed && request.scans().stream().allMatch(IndexStore::point)) {
                        needed = false;
                        for (var scan : request.scans()) if (descriptor.overlaps(scan) && open(descriptor).mayContain(scan.lower())) {
                            needed = true;
                            break;
                        }
                    }
                    if (needed) runs.add(pin(descriptor));
                }
            }
            sink.begin(request.ts(), request.scans().size());
            for (int i = 0; i < request.scans().size(); i++) {
                final int number = i;
                scan(request.scans().get(i), request.ts(), snapshots.get(i), runs, entry -> sink.entry(number, entry));
            }
        } catch (IOException error) {
            failed = true;
            throw error;
        } finally { SortedRun.closeAll(runs); }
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
            var opened = new SortedRun(file(descriptor));
            run = open.putIfAbsent(descriptor.name(), opened);
            if (run != null) opened.close();
            else run = opened;
        }
        return run;
    }

    /** The shared open file, retained for one reader; release it with {@code close}. */
    private SortedRun pin(Layout.Run descriptor) throws IOException {
        var run = open(descriptor);
        if (!run.retain()) throw new IOException("Sorted file closed during selection");
        return run;
    }

    /** Level-0 files stay with the journal; level-1 files are only created, read and deleted, never renamed. */
    private Path file(Layout.Run descriptor) {
        return (descriptor.level() == 0 ? directory : levelOne).resolve(descriptor.name());
    }

    private List<SortedRun> openRuns(List<Layout.Run> descriptors) throws IOException {
        List<SortedRun> result = new ArrayList<>();
        try {
            for (var descriptor : descriptors) result.add(new SortedRun(file(descriptor)));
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
                Layout.force(directory);
            }
            return new Protocol.BindingInfo(stored.binding(), stored.identity(), directory.toString());
        } catch (IOException error) { failed = true; throw error; }
    }

    public record Stats(long logicalMutationBytes, long walBytes, long flushBytes,
                        long compactionReadBytes, long compactionWriteBytes, long memoryCharge,
                        long memoryLimit, int runCount,
                        int frozenMemtables, long writeStallMillis) {}

    public Stats stats() throws IOException {
        try (Guard ignored = lock()) {
            refresh();
            return statistics();
        } catch (IOException error) { failed = true; throw error; }
    }

    private Stats statistics() throws IOException {
        long charge = memoryCharge + frozen.stream().mapToLong(Frozen::charge).sum();
        return new Stats(logicalBytes, journal.size() - MAGIC.length, layout.flushBytes(),
                layout.compactionReadBytes(), layout.compactionWriteBytes(), charge, memoryLimit,
                layout.runs().size(), frozen.size(), stallNanos / 1_000_000);
    }

    public Stats flush() throws IOException {
        try (Guard ignored = lock()) {
            refresh(true);
            flushMemory();
            return statistics();
        } catch (IOException error) { failed = true; throw error; }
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
        Layout.force(directory);
        return descriptor;
    }

    /** Under the lock: publishes the file if {@code full} is still the next checkpoint, else discards it. */
    private void install(Frozen full, String name, Layout.Run descriptor) throws IOException {
        if (frozen.isEmpty() || frozen.get(0) != full || layout.position() != full.start()) {
            // A flush by this or another handle already covers these journal bytes.
            Files.delete(directory.resolve(name));
            Layout.force(directory);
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
        try {
            while (!closed && !failed && !frozen.isEmpty()) {
                var oldest = frozen.get(0);
                String name = UUID.randomUUID() + ".sst";
                var descriptor = write(oldest, name);
                try (Guard ignored = lock()) {
                    refresh(true);
                    install(oldest, name, descriptor);
                }
                synchronized (frozenChanged) { frozenChanged.notifyAll(); }
            }
        } catch (IOException | RuntimeException error) {
            failed = true;
            synchronized (frozenChanged) { frozenChanged.notifyAll(); }
        }
    }

    /** Merges every sorted file into level 1. */
    public Stats compact() throws IOException {
        try {
            return compact(true);
        } catch (IOException error) { failed = true; throw error; }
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
        if (!pick().isEmpty() && compacting.compareAndSet(false, true)) compactor.execute(() -> {
            try {
                do compact(false); while (!closed && !failed && !pickNow().isEmpty());
            } catch (IOException | RuntimeException error) {
                failed = true;
            } finally {
                compacting.set(false);
            }
        });
    }

    private List<Layout.Run> pickNow() throws IOException {
        try (Guard ignored = lock()) {
            refresh(true);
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
        try (Guard ignored = lock()) {
            refresh(true);
            selected = all ? layout.runs() : pick();
            if (all ? selected.size() < 2 : selected.isEmpty()) return statistics();
        }
        // Opening reads every input's directory and filter, so it happens outside the lock; an input that
        // is already gone was replaced by another compaction, which this one would lose to anyway.
        try {
            inputs = openRuns(selected);
        } catch (NoSuchFileException replaced) {
            return stats();
        }
        var outputs = new ArrayList<Layout.Run>();
        long output = 0, read;
        try {
            var sources = new ArrayList<SortedRun.Rows>();
            for (var input : inputs) sources.add(input.all());
            long rows = inputs.stream().mapToLong(SortedRun::count).sum();
            long bytes = selected.stream().mapToLong(Layout.Run::bytes).sum();
            // Each output's Bloom filter is sized for the rows that fit in one split file.
            long keys = Math.min(rows, levelOneBytes / Math.max(1, bytes / Math.max(1, rows)) + 1);
            var merged = new SortedRun.Peeking(SortedRun.merge(sources, false));
            while (merged.peek() != null) {
                var descriptor = SortedRun.write(levelOne.resolve(UUID.randomUUID() + ".sst"), merged, keys, 1, levelOneBytes);
                outputs.add(descriptor);
                output += descriptor.bytes();
            }
            read = inputs.stream().mapToLong(input -> input.bytesRead.get()).sum();
        } catch (IOException | RuntimeException error) {
            for (var descriptor : outputs) Files.deleteIfExists(file(descriptor));
            throw error;
        } finally { SortedRun.closeAll(inputs); }
        final List<Layout.Run> obsolete;
        final Stats stats;
        try (Guard ignored = lock()) {
            refresh(true);
            boolean accepted = layout.runs().containsAll(selected);
            var runs = new ArrayList<>(layout.runs());
            if (accepted) {
                runs.removeAll(selected);
                runs.addAll(outputs);
            }
            Layout.force(levelOne);
            var replacement = new Layout(layout.generation() + 1, layout.position(), layout.logicalBytes(), layout.flushBytes(), layout.compactionReadBytes() + read,
                    layout.compactionWriteBytes() + output, runs);
            publish(replacement);
            obsolete = accepted ? selected : outputs;
            stats = statistics();
        }
        // The published layout no longer names these files, so unlinking them needs no lock; readers
        // that pinned one keep its open descriptor until their scan ends.
        for (var old : obsolete) Files.delete(file(old));
        Layout.force(directory);
        Layout.force(levelOne);
        return stats;
    }

    private void refresh() throws IOException { refresh(false); }

    /**
     * Every layout replacement appends a journal marker, so an unchanged journal length means
     * nothing to replay or reload. Writers of a new layout pass {@code reload} to start from the
     * saved layout even if its marker was lost in a crash.
     */
    private void refresh(boolean reload) throws IOException {
        if (!reload && journal.size() == position) return;
        Layout current = Layout.load(directory);
        if (current.generation() < layout.generation() || current.position() < layout.position())
            throw new IOException("Layout moved backwards");
        if (current.position() != layout.position()) {
            memory = new TreeMap<>();
            memoryCharge = 0;
            frozen = List.of(); // another handle's flush covers or will replay these bytes
            position = current.position();
            logicalBytes = current.logicalBytes();
        }
        setLayout(current);
        long end = journal.size();
        if (end < position) throw new IOException("Journal shrank; refusing stale cached state");
        if (end > position) journal.force(true);
        while (position < end) {
            if (end - position < 4) throw new EOFException("Incomplete journal frame; retained for diagnosis");
            int length = readFully(4, position).getInt();
            if (length < 1 || length > Protocol.MAX_BYTES) throw new IOException("Invalid journal frame length");
            long frameSize = 4L + length + 32 + 4;
            if (end - position < frameSize)
                throw new EOFException("Incomplete journal frame; retained for diagnosis");
            ByteBuffer body = readFully(length + 32 + 4, position + 4);
            byte[] payload = new byte[length];
            byte[] checksum = new byte[32];
            body.get(payload).get(checksum);
            int seal = body.getInt();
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
            if (memoryCharge >= memoryLimit) flushMemory();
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

    private Guard lock() throws IOException {
        if (closed || failed) throw new IOException("Store is closed or failed; reopen after diagnosis");
        long deadline = System.nanoTime() + LOCK_TIMEOUT_NANOS;
        try {
            if (!localLock.tryLock(LOCK_TIMEOUT_NANOS, TimeUnit.NANOSECONDS))
                throw new IOException("Publication lock timed out after 5 seconds");
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted waiting for local publication lock", interrupted);
        }
        try {
            // A holder of the lock may have failed or closed this handle while we waited.
            if (closed || failed) throw new IOException("Store is closed or failed; reopen after diagnosis");
            return acquireFileLock(deadline);
        } catch (IOException | RuntimeException error) {
            localLock.unlock();
            throw error;
        }
    }

    private Guard acquireFileLock(long deadline) throws IOException {
        while (true) {
            try {
                FileLock acquired = lockFile.tryLock();
                if (acquired != null) return new Guard(acquired);
            } catch (OverlappingFileLockException busyInThisJvm) {
                // Another store handle in this JVM holds the same OS lock.
            }
            if (System.nanoTime() >= deadline) throw new IOException("Publication lock timed out after 5 seconds");
            try {
                Thread.sleep(2);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IOException("Interrupted waiting for publication lock", interrupted);
            }
        }
    }

    private final class Guard implements AutoCloseable {
        private final FileLock fileLock;
        Guard(FileLock fileLock) { this.fileLock = fileLock; }
        @Override public void close() throws IOException {
            try {
                fileLock.release();
            } finally {
                localLock.unlock();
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
        replacement.save(directory);
        byte[] payload = Long.toString(replacement.generation()).getBytes(StandardCharsets.US_ASCII);
        byte[] marker = frame(payload, digest(payload), LAYOUT_SEAL);
        long at = journal.size();
        writeFully(ByteBuffer.wrap(marker), at);
        journal.force(true);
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
        for (var executor : List.of(writer, flusher, compactor)) {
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
        try {
            try {
                journal.close();
            } finally {
                try { SortedRun.closeAll(List.copyOf(open.values())); } finally { lockFile.close(); }
            }
        } finally {
            localLock.unlock();
        }
    }
}
