package org.relive;

import org.relive.MetaStore.Shard;

import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;

/**
 * Process-wide layouts by metadata location, index, storage identity and shard, shared by every client of the process.
 *
 * <p>An entry holds one complete {@link Layout} with the time its authoritative head read began. A refresh reads the head
 * H, applies the contiguous events after its layout through H (or loads the checkpoint the head names, then the events
 * after it), and only then replaces the entry in one step; a refresh whose result is older than the installed layout is
 * discarded. Queries keep the layout they took, so a replacement never changes a running query. No monitor is held
 * across a metadata request.
 *
 * <p>The age of a layout is measured from the start of the head read that established it, never from when its events or
 * checkpoint arrived, nor from a later read of older metadata. A layout installed from a confirmed publication of this
 * process counts from the start of that conditional append, which proved the head's generation.
 *
 * <p>A read that may begin on a cached layout takes it while it is within the read's age limit; past half that limit the
 * read also starts one refresh in the background, unless one is running, and does not wait for it. Only a read whose
 * limit the layout exceeds, or whose dependency it does not cover, waits for a refresh.
 */
final class LayoutCache {
    /** The metadata a client reads, by location: clients of one location and index share layouts. */
    record Scope(Object metadata, String index, UUID storage, String shard) {}

    /** One complete layout and when the head read that established it began, in {@link System#nanoTime} units. */
    static final class Snapshot {
        final Layout layout;
        final long headStarted;
        final long installed;
        final AtomicInteger readers = new AtomicInteger();

        Snapshot(Layout layout, long headStarted) {
            this.layout = layout;
            this.headStarted = headStarted;
            this.installed = System.nanoTime();
        }

        long generation() { return layout.generation(); }
        long ageNanos(long now) { return now - headStarted; }
    }

    /** Counters of one entry; see {@link #stats}. */
    static final class Counters {
        final LongAdder cachedHits = new LongAdder(), dependencyHits = new LongAdder(), freshWaits = new LongAdder(),
                coalescedWaits = new LongAdder(), periodicRefreshes = new LongAdder(), expiredRefreshes = new LongAdder(),
                coldStarts = new LongAdder(), catchUps = new LongAdder(), refreshes = new LongAdder(),
                refreshFailures = new LongAdder(), headReads = new LongAdder(), eventReads = new LongAdder(),
                events = new LongAdder(), eventBytes = new LongAdder(), checkpointLoads = new LongAdder(),
                checkpointLines = new LongAdder(), checkpointBytes = new LongAdder(), gapRecoveries = new LongAdder(),
                staleDiscarded = new LongAdder(), published = new LongAdder(),
                backgroundRefreshes = new LongAdder(), backgroundFailures = new LongAdder();
        final Latency refresh = new Latency(), wait = new Latency();
    }

    private static final ScheduledExecutorService TIMER = Executors.newSingleThreadScheduledExecutor(work -> {
        var thread = new Thread(work, "relive-layout-refresh");
        thread.setDaemon(true);
        return thread;
    });
    private static final ConcurrentHashMap<Scope, Entry> ENTRIES = new ConcurrentHashMap<>();
    /** Estimated heap bytes of the shared entries' installed layouts, and the budget for them. */
    private static final java.util.concurrent.atomic.AtomicLong INSTALLED = new java.util.concurrent.atomic.AtomicLong();
    private static volatile long budget = 1L << 30;
    private static final LongAdder CAP_EVICTIONS = new LongAdder();

    private LayoutCache() {}

    private static boolean configured;

    /** Sets the budget for shared layouts; clients of a process share the largest value any of them configured. */
    static synchronized void limit(long bytes) {
        budget = configured ? Math.max(budget, bytes) : bytes;
        configured = true;
    }

    /** Test access: replaces the budget. */
    static synchronized void resetBudget(long bytes) {
        budget = bytes;
        configured = false;
    }

    static long budget() { return budget; }

    /** Totals of the shared layouts: budget, installed bytes, entries and how often the budget dropped a layout. */
    static Map<String, Object> totals() {
        var out = new LinkedHashMap<String, Object>();
        out.put("budget_bytes", budget);
        out.put("installed_bytes", INSTALLED.get());
        out.put("entries", ENTRIES.size());
        out.put("cap_evictions", CAP_EVICTIONS.sum());
        return out;
    }

    /**
     * Drops the installed layouts of the least recently used other entries while the shared layouts exceed the budget.
     * Called without any entry's monitor held; a dropped entry refreshes from its checkpoint and events on next use.
     */
    private static void enforce(Entry keep) {
        if (INSTALLED.get() <= budget) return;
        var candidates = new ArrayList<>(ENTRIES.values());
        candidates.sort(java.util.Comparator.comparingLong(entry -> entry.lastUsed));
        for (var entry : candidates) {
            if (INSTALLED.get() <= budget) break;
            if (entry != keep && entry.drop()) CAP_EVICTIONS.increment();
        }
    }

    /**
     * The shared entry of a scope. Each user registers under its own {@code user} token with the metadata store it reads
     * through, and releases that token when it closes; clients may share one store.
     */
    static Entry acquire(Scope scope, Shard shard, Object user, MetaStore metadata, Executor executor, long refreshNanos) {
        while (true) {
            var entry = ENTRIES.computeIfAbsent(scope, key -> new Entry(key, shard, executor, refreshNanos));
            if (entry.register(user, metadata)) return entry;
            ENTRIES.remove(scope, entry);
        }
    }

    /** An entry of one client only, as before layouts were shared: it is not found by other clients. */
    static Entry unshared(Shard shard, Object user, MetaStore metadata, Executor executor) {
        var entry = new Entry(new Scope(null, shard.index(), null, shard.id()), shard, executor, 0);
        entry.register(user, metadata);
        return entry;
    }

    static List<Map<String, Object>> stats() {
        var out = new ArrayList<Map<String, Object>>();
        for (var entry : ENTRIES.values()) out.add(entry.stats());
        return out;
    }

    /** One scope's layout, its refreshes and its users. */
    static final class Entry {
        final Scope scope;
        final Shard shard;
        final Counters counters = new Counters();
        private final Executor executor;
        private final long refreshNanos;
        /** Each registered user's metadata store. */
        private final Map<Object, MetaStore> stores = new ConcurrentHashMap<>();
        /** Snapshots that running queries still hold; the current one included. */
        private final Set<Snapshot> held = ConcurrentHashMap.newKeySet();
        private volatile Snapshot current;
        /** When a read last asked for this entry's layout, for the budget's eviction order. */
        private volatile long lastUsed = System.nanoTime();
        // Under this monitor: the estimate of the current layout that INSTALLED counts, for shared entries.
        private long counted;
        // Under this monitor: one refresh runs and at most one waits, as in Coalescer, with the start of the running one.
        private CompletableFuture<Snapshot> running, queued;
        private long runningStarted;
        private boolean closed;
        private ScheduledFuture<?> periodic;
        // Under this monitor: refresh failures.
        private long failingSince = -1, longestFailure;
        private String lastFailure;

        private Entry(Scope scope, Shard shard, Executor executor, long refreshNanos) {
            this.scope = scope;
            this.shard = shard;
            this.executor = executor;
            this.refreshNanos = refreshNanos;
        }

        private synchronized boolean register(Object user, MetaStore metadata) {
            if (closed) return false;
            stores.put(user, metadata);
            if (refreshNanos > 0 && periodic == null) schedule();
            return true;
        }

        /** A user closes; the entry stops refreshing once no user is left. */
        synchronized void release(Object user) {
            stores.remove(user);
            if (!stores.isEmpty()) return;
            closed = true;
            if (periodic != null) periodic.cancel(false);
            periodic = null;
            if (scope.metadata() != null) ENTRIES.remove(scope, this);
            INSTALLED.addAndGet(-counted);
            counted = 0;
        }

        /** Next periodic refresh after the period with ±20% jitter, so instances do not refresh in step. */
        private void schedule() {
            long jitter = refreshNanos / 5;
            long delay = refreshNanos - jitter + ThreadLocalRandom.current().nextLong(2 * jitter + 1);
            periodic = TIMER.schedule(() -> {
                var snapshot = current;
                // A refresh that a query started recently already did the work.
                if (snapshot == null || snapshot.ageNanos(System.nanoTime()) >= refreshNanos / 2) {
                    counters.periodicRefreshes.increment();
                    refresh().whenComplete((ignored, failure) -> reschedule());
                } else reschedule();
            }, delay, TimeUnit.NANOSECONDS);
        }

        private synchronized void reschedule() { if (!closed) schedule(); }

        Snapshot current() { return current; }

        /** A layout whose head read began at or after {@code since}. */
        Snapshot fresh(long since) throws IOException {
            lastUsed = System.nanoTime();
            var snapshot = current;
            if (snapshot != null && snapshot.headStarted >= since) {
                counters.coalescedWaits.increment();
                return snapshot;
            }
            counters.freshWaits.increment();
            return await(since);
        }

        /**
         * A layout of at least generation {@code required}, no older than {@code maxAgeNanos}. The cached layout is used
         * when it qualifies, and renewed in the background once it is older than half the limit; otherwise one refresh,
         * started after this call, decides.
         */
        Snapshot atLeast(long required, long maxAgeNanos) throws IOException {
            long now = System.nanoTime();
            lastUsed = now;
            var snapshot = current;
            if (snapshot != null && snapshot.generation() >= required && snapshot.ageNanos(now) <= maxAgeNanos) {
                (required > 0 ? counters.dependencyHits : counters.cachedHits).increment();
                if (snapshot.ageNanos(now) > maxAgeNanos / 2) renew();
                return snapshot;
            }
            if (snapshot == null) counters.coldStarts.increment();
            else if (snapshot.generation() < required) counters.catchUps.increment();
            else counters.expiredRefreshes.increment();
            var refreshed = await(now);
            if (refreshed.generation() < required)
                throw new IOException("Shard " + shard + " has no layout of generation " + required + " after a head read at "
                        + refreshed.generation() + "; the dependency names another index or shard");
            return refreshed;
        }

        private Snapshot await(long since) throws IOException {
            long started = System.nanoTime();
            try {
                while (true) {
                    var snapshot = Futures.join(refreshStartingAfter(since));
                    if (snapshot.headStarted >= since) return snapshot;
                }
            } finally {
                counters.wait.record(System.nanoTime() - started);
            }
        }

        /** Starts a refresh that no read waits for, unless one is running; its failure fails no read. */
        private void renew() {
            CompletableFuture<Snapshot> started;
            synchronized (this) {
                if (running != null || closed) return;
                counters.backgroundRefreshes.increment();
                started = refresh();
            }
            started.whenComplete((ignored, failure) -> { if (failure != null) counters.backgroundFailures.increment(); });
        }

        /** A refresh that starts after {@code since}: the running one if it did, else the queued one. */
        private synchronized CompletableFuture<Snapshot> refreshStartingAfter(long since) {
            if (running != null && runningStarted >= since) return running;
            return refresh();
        }

        /** Starts a refresh now, or returns the one queued behind the running refresh. */
        synchronized CompletableFuture<Snapshot> refresh() {
            if (running == null) {
                running = new CompletableFuture<>();
                runningStarted = System.nanoTime();
                start(running);
                return running;
            }
            if (queued == null) queued = new CompletableFuture<>();
            return queued;
        }

        private void start(CompletableFuture<Snapshot> future) {
            executor.execute(() -> {
                Snapshot value = null;
                Throwable failure = null;
                try { value = load(); }
                catch (Throwable thrown) { failure = thrown; }
                synchronized (this) {
                    running = queued;
                    queued = null;
                    if (running != null) {
                        runningStarted = System.nanoTime();
                        start(running);
                    }
                    long now = System.nanoTime();
                    if (failure == null) {
                        if (failingSince >= 0) longestFailure = Math.max(longestFailure, now - failingSince);
                        failingSince = -1;
                    } else {
                        if (failingSince < 0) failingSince = now;
                        lastFailure = String.valueOf(failure);
                    }
                }
                if (failure == null) future.complete(value);
                else future.completeExceptionally(failure);
            });
        }

        /** Reads the head, brings a copy of the current layout up to it, and installs the result if it is newer. */
        private Snapshot load() throws IOException {
            while (true) {
                var metadata = store();
                try {
                    return load(metadata);
                } catch (IOException | RuntimeException failure) {
                    // The client whose store this was closed during the refresh; another client's store decides.
                    if (stores.containsValue(metadata) || stores.isEmpty()) throw failure;
                }
            }
        }

        private Snapshot load(MetaStore metadata) throws IOException {
            long started = System.nanoTime();
            counters.refreshes.increment();
            try {
                // Taken before the head read: whatever installed it completed earlier, so the head is at least as new.
                var base = current;
                counters.headReads.increment();
                var head = metadata.head(shard);
                var layout = base == null ? Layout.EMPTY : base.layout;
                if (layout.generation() > head.generation()) {
                    // Another head read already saw more; this one cannot be older than the installed layout's.
                    counters.staleDiscarded.increment();
                    throw new IOException("Shard layout moved backwards: " + shard);
                }
                layout = advance(metadata, layout, head);
                var installed = install(layout, started);
                enforce(this);
                return installed;
            } catch (IOException | RuntimeException failure) {
                counters.refreshFailures.increment();
                throw failure;
            } finally {
                counters.refresh.record(System.nanoTime() - started);
            }
        }

        /**
         * The layout at the head's generation: the events after {@code layout}, or the head's checkpoint and the events
         * after it when the checkpoint is newer or the events after {@code layout} are no longer contiguous.
         */
        private Layout advance(MetaStore metadata, Layout layout, MetaStore.ShardHead head) throws IOException {
            try {
                if (layout.generation() < head.checkpoint() && head.generation() - layout.generation() > 2L * (head.generation() - head.checkpoint()) + 64)
                    return checkpoint(metadata, head);
                return replay(metadata, layout, head.generation());
            } catch (EventGap gap) {
                if (head.checkpoint() <= layout.generation()) throw new IOException("Layout events missing after the latest checkpoint for " + shard, gap);
                counters.gapRecoveries.increment();
                return checkpoint(metadata, head);
            }
        }

        private Layout checkpoint(MetaStore metadata, MetaStore.ShardHead head) throws IOException {
            counters.checkpointLoads.increment();
            var layout = metadata.checkpoint(head);
            long bytes = 0, lines = 0;
            for (var line : layout.lines()) { bytes += line.length() + 1; lines++; }
            counters.checkpointLines.add(lines);
            counters.checkpointBytes.add(bytes);
            return replay(metadata, layout, head.generation());
        }

        private Layout replay(MetaStore metadata, Layout layout, long through) throws IOException {
            if (layout.generation() == through) return layout;
            List<LayoutEvent> events;
            counters.eventReads.increment();
            try {
                events = metadata.events(shard, layout.generation(), through);
            } catch (MetaStore.MissingEvents gap) {
                throw new EventGap(gap);
            }
            if (events.size() != through - layout.generation()) throw new EventGap(null);
            try {
                for (var event : events) {
                    layout = layout.apply(event);
                    counters.events.increment();
                    counters.eventBytes.add(event.encode().length());
                }
            } catch (IllegalArgumentException invalid) {
                throw new IOException("Invalid layout history for " + shard, invalid);
            }
            return layout;
        }

        /**
         * Installs a complete layout established by a head read, or by a conditional append, that began at
         * {@code headStarted}; an older layout leaves the entry unchanged. Returns the entry's layout afterwards.
         */
        synchronized Snapshot install(Layout layout, long headStarted) {
            var installed = current;
            if (installed != null) {
                if (layout.generation() < installed.generation()) {
                    counters.staleDiscarded.increment();
                    // The installed layout is newer and was established no earlier than this head read began.
                    return installed.headStarted >= headStarted ? installed : (current = new Snapshot(installed.layout, headStarted));
                }
                if (layout.generation() == installed.generation() && installed.headStarted >= headStarted) return installed;
                // Same generation: keep the layout object, and with it its file index, and only renew its time.
                if (layout.generation() == installed.generation()) layout = installed.layout;
            }
            if (scope.metadata() != null && !closed) {
                long estimate = estimate(layout);
                INSTALLED.addAndGet(estimate - counted);
                counted = estimate;
            }
            return current = new Snapshot(layout, headStarted);
        }

        /** A layout this process built by appending its event at {@code layout.generation()}. */
        void published(Layout layout, long appendStarted) {
            counters.published.increment();
            install(layout, appendStarted);
            enforce(this);
        }

        /** Forgets the installed layout for the budget; false when there was none or a read holds it as current. */
        private synchronized boolean drop() {
            var snapshot = current;
            if (snapshot == null || snapshot.readers.get() > 0) return false;
            current = null;
            INSTALLED.addAndGet(-counted);
            counted = 0;
            return true;
        }

        private MetaStore store() throws IOException {
            for (var store : stores.values()) return store;
            throw new IOException("No open client reads shard " + shard);
        }

        /** Marks a snapshot as used by a running query until {@link #unhold}. */
        void hold(Snapshot snapshot) {
            snapshot.readers.incrementAndGet();
            held.add(snapshot);
        }

        void unhold(Snapshot snapshot) {
            if (snapshot.readers.decrementAndGet() == 0) held.remove(snapshot);
        }

        Map<String, Object> stats() {
            var out = new LinkedHashMap<String, Object>();
            long now = System.nanoTime();
            var snapshot = current;
            var c = counters;
            out.put("index", scope.index());
            out.put("storage", String.valueOf(scope.storage()));
            out.put("shard", scope.shard());
            out.put("clients", stores.size());
            out.put("generation", snapshot == null ? -1 : snapshot.generation());
            out.put("age_ms", snapshot == null ? -1 : snapshot.ageNanos(now) / 1e6);
            out.put("files", snapshot == null ? 0 : snapshot.layout.segments().size() + snapshot.layout.level0().size()
                    + snapshot.layout.level1().size());
            out.put("layout_bytes_estimate", snapshot == null ? 0 : estimate(snapshot.layout));
            int older = 0;
            long oldest = 0, heldBytes = 0;
            for (var other : held) {
                if (other == snapshot) continue;
                older++;
                oldest = Math.max(oldest, now - other.installed);
                heldBytes += estimate(other.layout);
            }
            out.put("held_older_layouts", older);
            out.put("held_older_layout_bytes_estimate", heldBytes);
            out.put("oldest_held_layout_ms", oldest / 1e6);
            out.put("cached_hits", c.cachedHits.sum());
            out.put("dependency_hits", c.dependencyHits.sum());
            out.put("fresh_waits", c.freshWaits.sum());
            out.put("coalesced_waits", c.coalescedWaits.sum());
            out.put("periodic_refreshes", c.periodicRefreshes.sum());
            out.put("expired_refreshes", c.expiredRefreshes.sum());
            out.put("background_refreshes", c.backgroundRefreshes.sum());
            out.put("background_failures", c.backgroundFailures.sum());
            out.put("cold_starts", c.coldStarts.sum());
            out.put("catch_ups", c.catchUps.sum());
            out.put("refreshes", c.refreshes.sum());
            out.put("refresh_failures", c.refreshFailures.sum());
            out.put("head_reads", c.headReads.sum());
            out.put("event_reads", c.eventReads.sum());
            out.put("events", c.events.sum());
            out.put("event_bytes", c.eventBytes.sum());
            out.put("checkpoint_loads", c.checkpointLoads.sum());
            out.put("checkpoint_lines", c.checkpointLines.sum());
            out.put("checkpoint_bytes", c.checkpointBytes.sum());
            out.put("gap_recoveries", c.gapRecoveries.sum());
            out.put("stale_discarded", c.staleDiscarded.sum());
            out.put("published_installs", c.published.sum());
            synchronized (this) {
                out.put("failing_ms", failingSince < 0 ? 0 : (now - failingSince) / 1e6);
                out.put("longest_failure_ms", Math.max(longestFailure, failingSince < 0 ? 0 : now - failingSince) / 1e6);
                out.put("last_failure", lastFailure);
            }
            out.put("refresh_latency", Latency.describe(c.refresh.fine()));
            out.put("wait_latency", Latency.describe(c.wait.fine()));
            return out;
        }
    }

    /** Approximate heap bytes of a layout's descriptors and its file index. */
    static long estimate(Layout layout) {
        return 512L + 360L * layout.segments().size() + 300L * (layout.level0().size() + layout.level1().size());
    }

    /** The events after a layout are no longer contiguous in the log. */
    private static final class EventGap extends IOException {
        EventGap(Throwable cause) { super("Missing layout events", cause); }
    }
}
