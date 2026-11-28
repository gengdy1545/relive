package org.relive;

import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * A process-wide, byte-bounded cache of open segments and SSTs and of decoded SST blocks, shared by clients.
 * No monitor is held across file or object I/O: different files open independently, and concurrent opens of one
 * file, like concurrent misses of one block, share a single load.
 *
 * <p>One budget covers both. Open resources (decoded segment rows, SST directories and Bloom filters) come first and
 * may hold up to 7/8 of it; SST blocks hold the rest and at least 1/8. When resources exceed their share, idle ones are
 * closed least recently used first: sealed segments and SSTs before active segments, whose rebuild repeats the decoding
 * of a whole segment. A resource in use by a query is never closed, so pinned resources can hold the cache above its
 * budget; {@link #snapshot} reports by how much and for how long.
 */
final class ReadCache {
    /** What a resource holds, for eviction order and accounting. */
    enum Kind { ACTIVE_SEGMENT, SEALED_SEGMENT, SST, OTHER }

    interface Resource extends Closeable {
        /** Bytes the resource currently retains; resources may grow while pinned. */
        long weight();
        default Kind kind() { return Kind.OTHER; }
    }

    interface Sized { long bytes(); }

    @FunctionalInterface interface Opener<T> { T open() throws IOException; }

    /** A pinned resource stays open until every pin is released. */
    final class Pin<T extends Resource> implements AutoCloseable {
        private final Slot slot;
        private final T resource;
        private final boolean reopened;
        private boolean released;

        private Pin(Slot slot, T resource, boolean reopened) {
            this.slot = slot;
            this.resource = resource;
            this.reopened = reopened;
        }

        T get() { return resource; }

        /** Whether this pin opened the resource again after an earlier copy of it was evicted. */
        boolean reopened() { return reopened; }

        @Override public void close() {
            synchronized (this) {
                if (released) return;
                released = true;
            }
            synchronized (slot) { slot.pins--; slot.touched = clock.incrementAndGet(); }
            trim();
        }
    }

    private static final class Slot {
        final Object key;
        Resource resource;
        CompletableFuture<Resource> loading;
        int pins;
        long touched;

        Slot(Object key) { this.key = key; }
    }

    private static final int MAX_OPEN = 4096, REMEMBERED_EVICTIONS = 65_536;
    private static final long TRIM_INTERVAL_NANOS = 50_000_000L;
    private static volatile ReadCache shared;

    private final ConcurrentHashMap<Object, Slot> slots = new ConcurrentHashMap<>();
    private final LinkedHashMap<Object, Object> blocks = new LinkedHashMap<>(256, 0.75f, true);
    private final ConcurrentHashMap<Object, CompletableFuture<Sized>> loadingBlocks = new ConcurrentHashMap<>();
    /** Keys of recently evicted resources and their kind, to recognize rebuilds. */
    private final LinkedHashMap<Object, Kind> evicted = new LinkedHashMap<>(256, 0.75f, false);
    private final AtomicLong clock = new AtomicLong();
    // Starts one interval back, so the first release may trim; only differences of nanoTime readings are compared.
    private final AtomicLong lastTrim = new AtomicLong(System.nanoTime() - TRIM_INTERVAL_NANOS);
    private volatile long budget;
    private long blockBytes;
    /** Resource bytes at the last trim; blocks yield to them. */
    private volatile long resourceBytes;
    // Under this monitor: accounting of the last trim and of time over budget.
    private final long[] byKind = new long[Kind.values().length];
    private long pinnedBytes, openResources, trims, overSince = -1, overNanos, overMaximum, peakTotal;
    private String overReason = "";

    /** A cache of its own; clients use {@link #shared}. */
    ReadCache(long budget) { this.budget = budget; }

    /** Every client in the process shares one cache; the budget is the largest any client requests. */
    static synchronized ReadCache shared(long budget) {
        if (shared == null) shared = new ReadCache(budget);
        else shared.budget = Math.max(shared.budget, budget);
        return shared;
    }

    /** The process cache, or null before any client opened it. */
    static ReadCache shared() { return shared; }

    long budget() { return budget; }

    <T extends Resource> Pin<T> pin(Object key, Class<T> type, Opener<T> opener) throws IOException {
        while (true) {
            var slot = slots.computeIfAbsent(key, Slot::new);
            CompletableFuture<Resource> loading;
            boolean opening = false;
            synchronized (slot) {
                if (slots.get(key) != slot) continue; // Dropped by a concurrent trim.
                // A pinned slot is never trimmed, also while it loads.
                slot.pins++;
                slot.touched = clock.incrementAndGet();
                if (slot.resource != null) return new Pin<>(slot, type.cast(slot.resource), false);
                if (slot.loading == null) {
                    slot.loading = new CompletableFuture<>();
                    opening = true;
                }
                loading = slot.loading;
            }
            boolean reopened = false;
            if (opening) {
                synchronized (evicted) { reopened = evicted.remove(key) != null; }
                Resource opened = null;
                Throwable failure = null;
                try { opened = opener.open(); }
                catch (IOException | RuntimeException | Error error) { failure = error; }
                synchronized (slot) {
                    slot.loading = null;
                    slot.resource = opened;
                }
                if (failure == null) loading.complete(opened);
                else loading.completeExceptionally(failure);
            }
            try {
                return new Pin<>(slot, type.cast(Futures.join(loading)), reopened);
            } catch (IOException | RuntimeException failed) {
                synchronized (slot) {
                    slot.pins--;
                    if (slot.pins == 0 && slot.resource == null && slot.loading == null) slots.remove(key, slot);
                }
                throw failed;
            }
        }
    }

    /** Closes idle resources until they fit their share and the open limit; sealed and SST resources go first. */
    private void trim() {
        long now = System.nanoTime();
        long last = lastTrim.get();
        // Weights grow only during pinned reads; scanning every release is unnecessary.
        if (now - last < TRIM_INTERVAL_NANOS && slots.size() <= MAX_OPEN || !lastTrim.compareAndSet(last, now)) return;
        long total = 0, pinned = 0;
        int open = 0;
        long[] kinds = new long[Kind.values().length];
        record Idle(Slot slot, int rank, long touched) {}
        var idle = new ArrayList<Idle>();
        for (var slot : slots.values()) {
            synchronized (slot) {
                if (slot.resource == null) continue;
                long weight = slot.resource.weight();
                total += weight;
                kinds[slot.resource.kind().ordinal()] += weight;
                open++;
                // Kind and recency are captured here: both may change while the list is sorted.
                if (slot.pins == 0) idle.add(new Idle(slot, slot.resource.kind() == Kind.ACTIVE_SEGMENT ? 1 : 0, slot.touched));
                else pinned += weight;
            }
        }
        long share = budget - budget / 8;
        if (total > share || open > MAX_OPEN) {
            // Inactive kinds first, each least recently used first.
            idle.sort(Comparator.comparingInt(Idle::rank).thenComparingLong(Idle::touched));
            for (var candidate : idle) {
                var slot = candidate.slot();
                if (total <= share && open <= MAX_OPEN) break;
                Resource evicted;
                long weight;
                synchronized (slot) {
                    if (slot.pins != 0 || slot.resource == null) continue;
                    evicted = slot.resource;
                    weight = evicted.weight();
                    total -= weight;
                    kinds[evicted.kind().ordinal()] -= weight;
                    open--;
                    slot.resource = null;
                    slots.remove(slot.key, slot);
                }
                remember(slot.key, evicted.kind());
                ProcessMetrics.resourceEvictedBytes.add(weight);
                (switch (evicted.kind()) {
                    case ACTIVE_SEGMENT -> ProcessMetrics.activeEvictions;
                    case SEALED_SEGMENT -> ProcessMetrics.sealedEvictions;
                    default -> ProcessMetrics.sstEvictions;
                }).increment();
                // Closing may wait for the filesystem; a later use opens a new resource under a new slot.
                try { evicted.close(); } catch (IOException ignored) { /* a later use reopens it */ }
            }
        }
        resourceBytes = total;
        long blocksHeld;
        synchronized (blocks) {
            evictBlocks();
            blocksHeld = blockBytes;
        }
        synchronized (this) {
            System.arraycopy(kinds, 0, byKind, 0, kinds.length);
            pinnedBytes = pinned;
            openResources = open;
            trims++;
            long held = total + blocksHeld, over = held - budget;
            peakTotal = Math.max(peakTotal, held);
            if (over > 0) {
                if (overSince < 0) overSince = now;
                overMaximum = Math.max(overMaximum, over);
                overReason = pinned > share ? "pinned resources exceed their share" : "resources awaiting eviction";
            } else if (overSince >= 0) {
                overNanos += now - overSince;
                overSince = -1;
            }
        }
    }

    private void remember(Object key, Kind kind) {
        synchronized (evicted) {
            evicted.put(key, kind);
            var iterator = evicted.entrySet().iterator();
            while (evicted.size() > REMEMBERED_EVICTIONS && iterator.hasNext()) { iterator.next(); iterator.remove(); }
        }
    }

    /** A decoded block or null; the caller loads and stores misses. */
    @SuppressWarnings("unchecked")
    <V extends Sized> V block(Object key) {
        V found;
        synchronized (blocks) { found = (V) blocks.get(key); }
        if (found != null) ProcessMetrics.blockHits.increment();
        return found;
    }

    /** Null when the caller now owns the block's load and must report it as loaded or failed, else the load under way. */
    CompletableFuture<Sized> claim(Object key) {
        return loadingBlocks.putIfAbsent(key, new CompletableFuture<>());
    }

    void loaded(Object key, Sized value) {
        putBlock(key, value);
        var claimed = loadingBlocks.remove(key);
        if (claimed != null) claimed.complete(value);
    }

    void failed(Object key, Throwable failure) {
        var claimed = loadingBlocks.remove(key);
        if (claimed != null) claimed.completeExceptionally(failure);
    }

    void putBlock(Object key, Sized value) {
        ProcessMetrics.blockLoads.increment();
        ProcessMetrics.blockLoadedBytes.add(value.bytes());
        synchronized (blocks) {
            if (blocks.put(key, value) instanceof Sized previous) blockBytes -= previous.bytes();
            blockBytes += value.bytes();
            evictBlocks();
        }
    }

    /** Under the blocks monitor: blocks hold what resources leave of the budget, and at least 1/8 of it. */
    private void evictBlocks() {
        long limit = Math.max(budget / 8, budget - resourceBytes);
        var iterator = blocks.values().iterator();
        while (blockBytes > limit && iterator.hasNext()) {
            long bytes = ((Sized) iterator.next()).bytes();
            blockBytes -= bytes;
            iterator.remove();
            ProcessMetrics.blockEvictions.increment();
            ProcessMetrics.blockEvictedBytes.add(bytes);
        }
    }

    /** Accounting as of the last trim, plus current block bytes. */
    Map<String, Object> snapshot() {
        long blocksHeld;
        int blockCount;
        synchronized (blocks) {
            blocksHeld = blockBytes;
            blockCount = blocks.size();
        }
        var out = new LinkedHashMap<String, Object>();
        synchronized (this) {
            long now = System.nanoTime();
            out.put("budget", budget);
            out.put("resource_bytes", resourceBytes);
            out.put("active_segment_bytes", byKind[Kind.ACTIVE_SEGMENT.ordinal()]);
            out.put("sealed_segment_bytes", byKind[Kind.SEALED_SEGMENT.ordinal()]);
            out.put("sst_resource_bytes", byKind[Kind.SST.ordinal()]);
            out.put("other_resource_bytes", byKind[Kind.OTHER.ordinal()]);
            out.put("block_bytes", blocksHeld);
            out.put("blocks", blockCount);
            out.put("pinned_bytes", pinnedBytes);
            out.put("open_resources", openResources);
            out.put("trims", trims);
            out.put("total_bytes", resourceBytes + blocksHeld);
            out.put("peak_total_bytes", peakTotal);
            out.put("over_budget_bytes", Math.max(0, resourceBytes + blocksHeld - budget));
            out.put("over_budget_max_bytes", overMaximum);
            out.put("over_budget_nanos", overNanos + (overSince >= 0 ? now - overSince : 0));
            out.put("over_budget_reason", overReason);
        }
        return out;
    }
}
