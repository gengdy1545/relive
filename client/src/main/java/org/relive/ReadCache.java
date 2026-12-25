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
import java.util.concurrent.atomic.AtomicBoolean;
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
            boolean becameIdle;
            Kind idleKind;
            Resource retiredClosed = null;
            Kind retiredKind = null;
            long retiredWeight = 0;
            synchronized (slot) {
                syncAccountingLocked(slot);
                idleKind = slot.accountedKind;
                slot.pins--;
                slot.touched = clock.incrementAndGet();
                becameIdle = slot.pins == 0;
                if (becameIdle && slot.retired && slot.resource != null && slot.loading == null) {
                    retiredClosed = slot.resource;
                    retiredKind = slot.accountedKind;
                    retiredWeight = slot.accountedWeight;
                    slot.resource = null;
                    syncAccountingLocked(slot);
                    slots.remove(slot.key, slot);
                }
            }
            if (retiredClosed != null) {
                recordRetiredClosed(retiredKind, retiredWeight);
                try { retiredClosed.close(); } catch (IOException ignored) { /* retired */ }
                return;
            }
            trim(becameIdle, idleKind);
        }
    }

    private static final class Slot {
        final Object key;
        Resource resource;
        CompletableFuture<Resource> loading;
        int pins;
        long touched;
        long accountedWeight;
        Kind accountedKind;
        boolean retired;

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
    private final AtomicBoolean trimming = new AtomicBoolean();
    private final AtomicBoolean trimRequested = new AtomicBoolean();
    private volatile long lastUnrecoverableTotalNanos = System.nanoTime() - TRIM_INTERVAL_NANOS;
    private volatile long budget;
    private volatile long blockBytes;
    /** Resource bytes at the last trim; blocks yield to them. */
    private volatile long resourceBytes;
    /** Incremental open/close resource weight so headroom gates never lag 50 ms behind bursts of SST/segment opens. */
    private final AtomicLong liveResourceBytes = new AtomicLong();
    private final AtomicLong liveSealedBytes = new AtomicLong();
    private final AtomicLong inFlightSealedBytes = new AtomicLong();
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
                    if (failure == null) syncAccountingLocked(slot);
                }
                if (failure == null) {
                    loading.complete(opened);
                } else {
                    loading.completeExceptionally(failure);
                }
            }
            try {
                return new Pin<>(slot, type.cast(Futures.join(loading)), reopened);
            } catch (IOException | RuntimeException | Error failed) {
                Resource retiredClosed = null;
                Kind retiredKind = null;
                long retiredWeight = 0;
                synchronized (slot) {
                    slot.pins--;
                    if (slot.pins == 0 && slot.loading == null) {
                        if (slot.resource == null) {
                            slots.remove(key, slot);
                        } else if (slot.retired) {
                            syncAccountingLocked(slot);
                            retiredClosed = slot.resource;
                            retiredKind = slot.accountedKind;
                            retiredWeight = slot.accountedWeight;
                            slot.resource = null;
                            syncAccountingLocked(slot);
                            slots.remove(key, slot);
                        }
                    }
                }
                if (retiredClosed != null) {
                    recordRetiredClosed(retiredKind, retiredWeight);
                    try { retiredClosed.close(); } catch (IOException ignored) { /* retired */ }
                }
                throw failed;
            }
        }
    }

    private static int evictionRank(Kind kind) {
        return switch (kind) {
            case SEALED_SEGMENT -> 0;
            case SST, OTHER -> 1;
            case ACTIVE_SEGMENT -> 2;
        };
    }

    /** Under {@code synchronized (slot)}: syncs live resource and sealed-segment byte accounting atomically. */
    private void syncAccountingLocked(Slot slot) {
        Resource r = slot.resource;
        long newWeight = r == null ? 0L : r.weight();
        Kind newKind = r == null ? null : r.kind();
        long oldWeight = slot.accountedWeight;
        Kind oldKind = slot.accountedKind;
        long delta = newWeight - oldWeight;
        if (delta != 0) {
            slot.accountedWeight = newWeight;
            liveResourceBytes.addAndGet(delta);
        }
        if (oldKind != newKind) {
            if (oldKind == Kind.SEALED_SEGMENT) liveSealedBytes.addAndGet(-oldWeight);
            if (newKind == Kind.SEALED_SEGMENT) liveSealedBytes.addAndGet(newWeight);
            slot.accountedKind = newKind;
        } else if (newKind == Kind.SEALED_SEGMENT && delta != 0) {
            liveSealedBytes.addAndGet(delta);
        }
    }

    /** Dedicated budget cap for cached sealed segments (25% of cache budget) so sealed bursts never evict SSTs/blocks. */
    long sealedBudget() { return budget / 4; }

    /** Non-blocking reservation for loading an uncached cache-eligible sealed segment into ReadCache. */
    boolean tryReserveSealedLoad(long estBytes) {
        if (estBytes <= 0) return false;
        long cap = sealedBudget();
        if (estBytes > cap) return false;
        while (true) {
            long inFlight = inFlightSealedBytes.get();
            if (liveSealedBytes.get() + inFlight + estBytes > cap) return false;
            if (inFlightSealedBytes.compareAndSet(inFlight, inFlight + estBytes)) return true;
        }
    }

    void releaseSealedLoad(long estBytes) {
        if (estBytes > 0) inFlightSealedBytes.addAndGet(-estBytes);
    }

    long liveSealedBytes() { return liveSealedBytes.get(); }

    /**
     * Closes idle resources until they fit their share, the sealed-segment cap, and the open limit.
     * Eviction priority: {@code SEALED_SEGMENT} (0) < {@code SST/OTHER} (1) < {@code ACTIVE_SEGMENT} (2), LRU within tier.
     */
    private void trim(boolean becameIdle, Kind idleKind) {
        long now = System.nanoTime();
        long share = budget - budget / 8;
        long sealedShare = sealedBudget();
        boolean sealedUrgent = becameIdle && idleKind == Kind.SEALED_SEGMENT && liveSealedBytes.get() > sealedShare;
        boolean totalUrgent = becameIdle && liveResourceBytes.get() > share
                && (now - lastUnrecoverableTotalNanos >= TRIM_INTERVAL_NANOS);
        boolean urgent = slots.size() > MAX_OPEN || sealedUrgent || totalUrgent;
        if (!urgent && now - lastTrim.get() < TRIM_INTERVAL_NANOS) return;
        if (!trimming.compareAndSet(false, true)) {
            if (urgent) trimRequested.set(true);
            return;
        }
        runTrimPasses();
        if (trimRequested.getAndSet(false) && trimming.compareAndSet(false, true)) {
            runTrimPasses();
        }
    }

    private void runTrimPasses() {
        int pass = 0;
        try {
            do {
                trimOnce();
            } while (pass++ == 0 && trimRequested.getAndSet(false));
        } finally {
            trimming.set(false);
        }
    }

    private void trimOnce() {
        long now = System.nanoTime();
        lastTrim.set(now);
        long share = budget - budget / 8;
        long sealedShare = sealedBudget();
        long total = 0, pinned = 0;
        int open = 0;
        long[] kinds = new long[Kind.values().length];
        record Idle(Slot slot, Kind kind, int rank, long touched, long weight) {}
        var idle = new ArrayList<Idle>();
        for (var slot : slots.values()) {
            synchronized (slot) {
                if (slot.resource == null) continue;
                syncAccountingLocked(slot);
                long weight = slot.accountedWeight;
                Kind kind = slot.accountedKind;
                total += weight;
                kinds[kind.ordinal()] += weight;
                open++;
                // Kind, weight, and recency are captured here so Loop 2 accounting stays exact and non-negative.
                if (slot.pins == 0) idle.add(new Idle(slot, kind, evictionRank(kind), slot.touched, weight));
                else pinned += weight;
            }
        }
        long sealedHeld = kinds[Kind.SEALED_SEGMENT.ordinal()];
        int evictedCount = 0;
        if (sealedHeld > sealedShare || total > share || open > MAX_OPEN) {
            idle.sort(Comparator.comparingInt(Idle::rank).thenComparingLong(Idle::touched));
            for (var candidate : idle) {
                boolean overTotal = total > share || open > MAX_OPEN;
                boolean overSealed = candidate.rank() == 0 && sealedHeld > sealedShare;
                if (!overTotal && !overSealed) break;
                var slot = candidate.slot();
                Resource evicted;
                Kind actualKind;
                long actualWeight;
                synchronized (slot) {
                    if (slot.pins != 0 || slot.resource == null) continue;
                    syncAccountingLocked(slot);
                    actualKind = slot.accountedKind;
                    if (!overTotal && actualKind != Kind.SEALED_SEGMENT) continue;
                    evicted = slot.resource;
                    actualWeight = slot.accountedWeight;
                    slot.resource = null;
                    syncAccountingLocked(slot);
                    slots.remove(slot.key, slot);
                }
                evictedCount++;
                total -= candidate.weight();
                kinds[candidate.kind().ordinal()] -= candidate.weight();
                if (candidate.kind() == Kind.SEALED_SEGMENT) sealedHeld -= candidate.weight();
                open--;
                remember(slot.key, actualKind);
                ProcessMetrics.resourceEvictedBytes.add(actualWeight);
                (switch (actualKind) {
                    case ACTIVE_SEGMENT -> ProcessMetrics.activeEvictions;
                    case SEALED_SEGMENT -> ProcessMetrics.sealedEvictions;
                    default -> ProcessMetrics.sstEvictions;
                }).increment();
                // Closing may wait for the filesystem; a later use opens a new resource under a new slot.
                try { evicted.close(); } catch (IOException ignored) { /* a later use reopens it */ }
            }
        }
        if (total > share && evictedCount == 0) lastUnrecoverableTotalNanos = now;
        resourceBytes = Math.max(0L, total);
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
            long held = resourceBytes + blocksHeld, over = held - budget;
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

    private void recordRetiredClosed(Kind kind, long weight) {
        if (kind == Kind.SEALED_SEGMENT || kind == Kind.ACTIVE_SEGMENT) ProcessMetrics.retiredSegmentsPurged.increment();
        else ProcessMetrics.retiredRunsPurged.increment();
        resourceBytes = Math.max(0L, liveResourceBytes.get());
        synchronized (this) {
            if (kind != null) byKind[kind.ordinal()] = Math.max(0L, byKind[kind.ordinal()] - weight);
            openResources = Math.max(0L, openResources - 1);
        }
    }

    /**
     * Purges cached blocks and idle SST or segment resources retired by compaction/flush once no older layout snapshot
     * remains held. Pinned resources are marked retired and closed immediately on final unpin. Never increments
     * eviction counters or trips the eviction cooldown gate.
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
        long runsClosed = 0, segmentsClosed = 0;
        long[] kindRemoved = new long[Kind.values().length];
        for (var runKey : runKeys) {
            var slot = slots.get(runKey);
            if (slot == null) continue;
            Resource closed = null;
            Kind closedKind = null;
            long closedWeight = 0;
            synchronized (slot) {
                if (slots.get(runKey) != slot) continue;
                if (slot.pins == 0 && slot.resource != null && slot.loading == null) {
                    syncAccountingLocked(slot);
                    closed = slot.resource;
                    closedKind = slot.accountedKind;
                    closedWeight = slot.accountedWeight;
                    slot.resource = null;
                    syncAccountingLocked(slot);
                    slots.remove(slot.key, slot);
                } else if (slot.resource != null || slot.loading != null) {
                    slot.retired = true;
                }
            }
            if (closed != null) {
                if (closedKind == Kind.SEALED_SEGMENT || closedKind == Kind.ACTIVE_SEGMENT) segmentsClosed++;
                else runsClosed++;
                if (closedKind != null) kindRemoved[closedKind.ordinal()] += closedWeight;
                try { closed.close(); } catch (IOException ignored) { /* retired */ }
            }
        }
        long totalClosed = runsClosed + segmentsClosed;
        if (totalClosed > 0) {
            resourceBytes = Math.max(0L, liveResourceBytes.get());
            if (runsClosed > 0) ProcessMetrics.retiredRunsPurged.add(runsClosed);
            if (segmentsClosed > 0) ProcessMetrics.retiredSegmentsPurged.add(segmentsClosed);
            synchronized (this) {
                for (int i = 0; i < kindRemoved.length; i++)
                    if (kindRemoved[i] > 0) byKind[i] = Math.max(0L, byKind[i] - kindRemoved[i]);
                openResources = Math.max(0L, openResources - totalClosed);
            }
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
