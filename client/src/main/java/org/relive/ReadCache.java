package org.relive;

import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * A process-wide, byte-bounded cache of open segments and SSTs and of decoded SST blocks, shared by clients.
 * No monitor is held across file or object I/O: different files open independently, and concurrent opens of one
 * file, like concurrent misses of one block, share a single load.
 *
 * <p>One budget covers both. Open resources (decoded segment rows, SST directories and Bloom filters) come first and
 * may hold up to 7/8 of it; SST blocks hold the rest and at least 1/8. When resources exceed their share, idle ones are
 * closed least recently used first: sealed segments and SSTs before growing segments, whose rebuild repeats the decoding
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

    /** A cached block that tracks speculative prefetch residency and its owning run for O(run) purge. */
    interface SpeculativeBlock extends Sized {
        Object runIdentity();
        boolean speculative();
        /**
         * Atomically transitions speculative -> demanded; returns a non-null callback to run outside
         * the blocks monitor only on the winning transition.
         */
        Runnable detachSpeculativeHit();
        /**
         * Atomically clears speculative residency without crediting a hit (evictions, purges, overwrites).
         * Returns true only on the winning transition.
         */
        boolean dropSpeculative();
    }

    private static final class BlockLoad {
        final CompletableFuture<Sized> future = new CompletableFuture<>();
        boolean demanded;
        Sized published;
        BlockLoad(boolean demanded) { this.demanded = demanded; }
    }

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
        long accountedWeight;

        Slot(Object key) { this.key = key; }
    }

    private static final int MAX_OPEN = 4096, REMEMBERED_EVICTIONS = 65_536;
    private static final long TRIM_INTERVAL_NANOS = 50_000_000L;
    static final long EVICTION_COOLDOWN_NANOS = TimeUnit.SECONDS.toNanos(30);
    private static volatile ReadCache shared;

    private final ConcurrentHashMap<Object, Slot> slots = new ConcurrentHashMap<>();
    private final LinkedHashMap<Object, Object> blocks = new LinkedHashMap<>(256, 0.75f, true);
    /** Under the blocks monitor: run cache key -> currently cached block keys belonging to that run. */
    private final HashMap<Object, HashSet<Object>> runBlockKeys = new HashMap<>();
    private final ConcurrentHashMap<Object, BlockLoad> loadingBlocks = new ConcurrentHashMap<>();
    /** Keys of recently evicted resources and their kind, to recognize rebuilds. */
    private final LinkedHashMap<Object, Kind> evicted = new LinkedHashMap<>(256, 0.75f, false);
    private final AtomicLong clock = new AtomicLong();
    // Starts one interval back, so the first release may trim; only differences of nanoTime readings are compared.
    private final AtomicLong lastTrim = new AtomicLong(System.nanoTime() - TRIM_INTERVAL_NANOS);
    private volatile long budget;
    private volatile long blockBytes;
    /** Resource bytes at the last trim; blocks yield to them. */
    private volatile long resourceBytes;
    /** Incremental open/close resource weight so headroom gates never lag 50 ms behind bursts of SST opens. */
    private final AtomicLong liveResourceBytes = new AtomicLong();
    private volatile boolean hasBlockEviction;
    private volatile long lastBlockEvictionNanos;
    private final AtomicLong speculativeBlockBytes = new AtomicLong();
    private final AtomicLong inFlightSpeculativeBytes = new AtomicLong();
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

    /** Pins an already-loaded resource without triggering an open or inserting a slot on miss. */
    <T extends Resource> Pin<T> pinIfPresent(Object key, Class<T> type) {
        var slot = slots.get(key);
        if (slot == null) return null;
        synchronized (slot) {
            if (slots.get(key) != slot || slot.resource == null) return null;
            var resource = type.cast(slot.resource);
            slot.pins++;
            slot.touched = clock.incrementAndGet();
            return new Pin<>(slot, resource, false);
        }
    }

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
                    if (failure == null) {
                        long weight = opened.weight();
                        slot.accountedWeight = weight;
                        liveResourceBytes.addAndGet(weight);
                    }
                }
                if (failure == null) {
                    loading.complete(opened);
                } else {
                    loading.completeExceptionally(failure);
                }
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
                long delta = weight - slot.accountedWeight;
                if (delta != 0) {
                    slot.accountedWeight = weight;
                    liveResourceBytes.addAndGet(delta);
                }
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
                    long accounted = slot.accountedWeight;
                    total -= weight;
                    kinds[evicted.kind().ordinal()] -= weight;
                    open--;
                    slot.resource = null;
                    slot.accountedWeight = 0;
                    liveResourceBytes.addAndGet(-accounted);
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
        Runnable specHitCallback = null;
        synchronized (blocks) {
            found = (V) blocks.get(key);
            if (found instanceof SpeculativeBlock sb && sb.speculative()) {
                specHitCallback = sb.detachSpeculativeHit();
                if (specHitCallback != null) speculativeBlockBytes.addAndGet(-sb.bytes());
            }
        }
        if (found != null) ProcessMetrics.blockHits.increment();
        if (specHitCallback != null) {
            ProcessMetrics.prefetchHits.increment();
            specHitCallback.run();
        }
        return found;
    }

    /** Non-touching membership probe: never mutates LRU order, blockHits, or speculative state. */
    boolean containsBlock(Object key) {
        synchronized (blocks) { return blocks.containsKey(key); }
    }

    /** Null when the caller now owns the block's load and must report it as loaded or failed, else the load under way. */
    CompletableFuture<Sized> claim(Object key) {
        var created = new BlockLoad(true);
        var existing = loadingBlocks.putIfAbsent(key, created);
        if (existing == null) return null;
        Sized published;
        synchronized (existing) {
            existing.demanded = true;
            published = existing.published;
        }
        if (published != null) promotePublished(published);
        return existing.future;
    }

    /** Claims an uncached neighbor block speculatively without waiting or marking it foreground-demanded. */
    boolean tryClaimSpeculative(Object key) {
        return loadingBlocks.putIfAbsent(key, new BlockLoad(false)) == null;
    }

    /** If a speculatively claimed block entered the cache during the race window, satisfy any waiter and release claim. */
    boolean releaseSpeculativeIfCached(Object key) {
        Sized cached;
        synchronized (blocks) {
            if (!blocks.containsKey(key)) return false;
            cached = (Sized) blocks.get(key);
        }
        var load = loadingBlocks.remove(key);
        if (load != null) {
            boolean demanded;
            synchronized (load) {
                load.published = cached;
                demanded = load.demanded;
            }
            if (demanded) promotePublished(cached);
            load.future.complete(cached);
        }
        return true;
    }

    /** Gate 1: reserves in-flight speculative bytes iff headroom, eviction-cooldown, and speculative cap allow. */
    boolean tryReserveSpeculative(long bytes, long nowNanos) {
        if (bytes <= 0) return false;
        long cap = budget;
        long reserve = cap >= (512L << 20) ? Math.max(256L << 20, cap / 4) : cap / 4;
        long used = Math.max(0L, liveResourceBytes.get()) + blockBytes;
        long free = cap - used;
        if (free <= reserve) return false;
        if (hasBlockEviction && nowNanos - lastBlockEvictionNanos < EVICTION_COOLDOWN_NANOS) return false;
        long specCap = Math.min(256L << 20, (free - reserve) / 2);
        if (specCap < bytes) return false;
        while (true) {
            long inflight = inFlightSpeculativeBytes.get();
            if (speculativeBlockBytes.get() + inflight + bytes > specCap) return false;
            if (inFlightSpeculativeBytes.compareAndSet(inflight, inflight + bytes)) return true;
        }
    }

    void releaseSpeculative(long bytes) {
        if (bytes > 0) inFlightSpeculativeBytes.addAndGet(-bytes);
    }

    long speculativeBlockBytes() { return speculativeBlockBytes.get(); }
    long inFlightSpeculativeBytes() { return inFlightSpeculativeBytes.get(); }
    long liveResourceBytes() { return liveResourceBytes.get(); }

    boolean hasRecentBlockEviction(long nowNanos) {
        return hasBlockEviction && nowNanos - lastBlockEvictionNanos < EVICTION_COOLDOWN_NANOS;
    }

    void loaded(Object key, Sized value) {
        var load = loadingBlocks.get(key);
        Runnable preHit = detachIfAlreadyDemanded(load, value);
        ProcessMetrics.blockLoads.increment();
        ProcessMetrics.blockLoadedBytes.add(value.bytes());
        synchronized (blocks) {
            insertBlockLocked(key, value);
            evictBlocks();
        }
        if (load != null) {
            loadingBlocks.remove(key, load);
            boolean lateDemanded;
            synchronized (load) {
                load.published = value;
                lateDemanded = load.demanded;
            }
            if (preHit != null) {
                ProcessMetrics.prefetchHits.increment();
                preHit.run();
            } else if (lateDemanded) {
                promotePublished(value);
            }
            load.future.complete(value);
        }
    }

    /** Batch-publishes multiple blocks from one range GET under a single blocks monitor acquisition. */
    void loadedBatch(List<Object> keys, List<? extends Sized> values) {
        int n = keys.size();
        var loads = new BlockLoad[n];
        var preHits = new Runnable[n];
        long loadedBytes = 0;
        for (int i = 0; i < n; i++) {
            loads[i] = loadingBlocks.get(keys.get(i));
            preHits[i] = detachIfAlreadyDemanded(loads[i], values.get(i));
            loadedBytes += values.get(i).bytes();
        }
        ProcessMetrics.blockLoads.add(n);
        ProcessMetrics.blockLoadedBytes.add(loadedBytes);
        synchronized (blocks) {
            for (int i = 0; i < n; i++) insertBlockLocked(keys.get(i), values.get(i));
            evictBlocks();
        }
        for (int i = 0; i < n; i++) {
            var load = loads[i];
            if (load == null) continue;
            var value = values.get(i);
            loadingBlocks.remove(keys.get(i), load);
            boolean lateDemanded;
            synchronized (load) {
                load.published = value;
                lateDemanded = load.demanded;
            }
            if (preHits[i] != null) {
                ProcessMetrics.prefetchHits.increment();
                preHits[i].run();
            } else if (lateDemanded) {
                promotePublished(value);
            }
            load.future.complete(value);
        }
    }

    private static Runnable detachIfAlreadyDemanded(BlockLoad load, Sized value) {
        if (load == null || !(value instanceof SpeculativeBlock sb) || !sb.speculative()) return null;
        boolean demanded;
        synchronized (load) { demanded = load.demanded; }
        return demanded ? sb.detachSpeculativeHit() : null;
    }

    private void promotePublished(Sized value) {
        if (value instanceof SpeculativeBlock sb && sb.speculative()) {
            Runnable callback = sb.detachSpeculativeHit();
            if (callback != null) {
                speculativeBlockBytes.addAndGet(-sb.bytes());
                ProcessMetrics.prefetchHits.increment();
                callback.run();
            }
        }
    }

    void failed(Object key, Throwable failure) {
        var claimed = loadingBlocks.remove(key);
        if (claimed != null) claimed.future.completeExceptionally(failure);
    }

    void putBlock(Object key, Sized value) {
        ProcessMetrics.blockLoads.increment();
        ProcessMetrics.blockLoadedBytes.add(value.bytes());
        synchronized (blocks) {
            insertBlockLocked(key, value);
            evictBlocks();
        }
    }

    private void insertBlockLocked(Object key, Sized value) {
        Object previous = blocks.put(key, value);
        if (previous instanceof Sized prevSized) {
            blockBytes -= prevSized.bytes();
            boolean prevWasSpeculative = false;
            if (prevSized instanceof SpeculativeBlock prevSpec) {
                prevWasSpeculative = prevSpec.speculative() && prevSpec.dropSpeculative();
                if (prevWasSpeculative) speculativeBlockBytes.addAndGet(-prevSpec.bytes());
            }
            if (!prevWasSpeculative && value instanceof SpeculativeBlock newSpec && newSpec.speculative()) {
                // Never demote an already demanded block back to speculative, and never fabricate a RunHeat hit.
                newSpec.dropSpeculative();
            }
        }
        blockBytes += value.bytes();
        if (value instanceof SpeculativeBlock sb) {
            if (sb.speculative()) speculativeBlockBytes.addAndGet(sb.bytes());
            Object runId = sb.runIdentity();
            if (runId != null) runBlockKeys.computeIfAbsent(runId, ignored -> new HashSet<>()).add(key);
        }
    }

    /**
     * Purges cached blocks and idle SST resources belonging to runs retired by compaction/lower once no older
     * layout snapshot remains held. Never increments eviction counters or trips the eviction cooldown gate.
     */
    void purgeRuns(Collection<?> runKeys) {
        if (runKeys == null || runKeys.isEmpty()) return;
        long blocksRemoved = 0;
        synchronized (blocks) {
            for (var runKey : runKeys) {
                var keys = runBlockKeys.remove(runKey);
                if (keys == null) continue;
                for (var blockKey : keys) {
                    Object removed = blocks.remove(blockKey);
                    if (removed instanceof Sized sized) {
                        blockBytes -= sized.bytes();
                        blocksRemoved++;
                        if (removed instanceof SpeculativeBlock sb && sb.speculative() && sb.dropSpeculative())
                            speculativeBlockBytes.addAndGet(-sb.bytes());
                    }
                }
            }
        }
        if (blocksRemoved > 0) ProcessMetrics.retiredBlocksPurged.add(blocksRemoved);
        long runsClosed = 0;
        for (var runKey : runKeys) {
            var slot = slots.get(runKey);
            if (slot == null) continue;
            Resource closed = null;
            synchronized (slot) {
                if (slot.pins == 0 && slot.resource != null && slot.loading == null) {
                    closed = slot.resource;
                    long accounted = slot.accountedWeight;
                    slot.resource = null;
                    slot.accountedWeight = 0;
                    liveResourceBytes.addAndGet(-accounted);
                    slots.remove(slot.key, slot);
                }
            }
            if (closed != null) {
                runsClosed++;
                try { closed.close(); } catch (IOException ignored) { /* retired run */ }
            }
        }
        if (runsClosed > 0) {
            resourceBytes = Math.max(0L, liveResourceBytes.get());
            ProcessMetrics.retiredRunsPurged.add(runsClosed);
        }
    }

    /** Under the blocks monitor: blocks hold what resources leave of the budget, and at least 1/8 of it. */
    private void evictBlocks() {
        long limit = Math.max(budget / 8, budget - Math.max(0L, liveResourceBytes.get()));
        var iterator = blocks.entrySet().iterator();
        boolean evictedAny = false;
        while (blockBytes > limit && iterator.hasNext()) {
            var entry = iterator.next();
            Object key = entry.getKey();
            Sized value = (Sized) entry.getValue();
            long bytes = value.bytes();
            blockBytes -= bytes;
            iterator.remove();
            evictedAny = true;
            if (value instanceof SpeculativeBlock sb) {
                Object runId = sb.runIdentity();
                if (runId != null) {
                    var set = runBlockKeys.get(runId);
                    if (set != null && set.remove(key) && set.isEmpty()) runBlockKeys.remove(runId);
                }
                if (sb.speculative() && sb.dropSpeculative()) {
                    speculativeBlockBytes.addAndGet(-bytes);
                    ProcessMetrics.prefetchWastedEvictions.increment();
                }
            }
            ProcessMetrics.blockEvictions.increment();
            ProcessMetrics.blockEvictedBytes.add(bytes);
        }
        if (evictedAny) {
            lastBlockEvictionNanos = System.nanoTime();
            hasBlockEviction = true;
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
