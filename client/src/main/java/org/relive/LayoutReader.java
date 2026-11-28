package org.relive;

import org.relive.MetaStore.Shard;

import java.io.IOException;
import java.util.OptionalLong;
import java.util.concurrent.Executor;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Reads and changes one shard's layout for one client. Layouts come from a {@link LayoutCache} entry: shared by the
 * process's clients of the same metadata and index, or private to this client. A caller's fresh layout was read by a
 * strong head read that started after it asked.
 */
final class LayoutReader {
    /** True to append, false when the layout already reflects the intended change; throws if it no longer applies. */
    @FunctionalInterface interface Admission { boolean check(Layout layout) throws IOException; }

    private final MetaStore metadata;
    private final Shard shard;
    private final int attempts;
    private final ClientMetrics metrics;
    private final LayoutCache.Entry entry;
    private final boolean shared;

    /** A reader with a private layout, as maintenance uses. */
    LayoutReader(MetaStore metadata, Shard shard, int attempts, Executor executor, ClientMetrics metrics) {
        this.metadata = metadata;
        this.shard = shard;
        this.attempts = attempts;
        this.metrics = metrics;
        this.entry = LayoutCache.unshared(shard, this, metadata, executor);
        this.shared = false;
    }

    /** A reader of the shared layout of {@code scope}, refreshed in the background every {@code refreshNanos} if positive. */
    LayoutReader(MetaStore metadata, Shard shard, int attempts, Executor executor, ClientMetrics metrics,
                 LayoutCache.Scope scope, long refreshNanos) {
        this.metadata = metadata;
        this.shard = shard;
        this.attempts = attempts;
        this.metrics = metrics;
        this.entry = LayoutCache.acquire(scope, shard, this, metadata, executor, refreshNanos);
        this.shared = true;
    }

    LayoutCache.Entry entry() { return entry; }

    /** The layout at a head read that starts after this call. */
    Layout fresh() throws IOException { return freshSnapshot().layout; }

    LayoutCache.Snapshot freshSnapshot() throws IOException {
        long started = System.nanoTime();
        try { return entry.fresh(started); }
        finally { metrics.metadataNanos.add(System.nanoTime() - started); }
    }

    /** A layout of at least {@code generation} whose head read began at most {@code maxAgeNanos} ago. */
    LayoutCache.Snapshot atLeast(long generation, long maxAgeNanos) throws IOException {
        long started = System.nanoTime();
        try { return entry.atLeast(generation, maxAgeNanos); }
        finally { metrics.metadataNanos.add(System.nanoTime() - started); }
    }

    /**
     * Appends an event to the log, re-reading and re-admitting the layout after contention or an unknown outcome.
     * An event that already landed is reported at its generation instead of being appended again.
     */
    long publish(LayoutEvent event, MetaStore.Lease guard, Admission admission) throws IOException {
        IOException unknown = null;
        for (int attempt = 0; attempt < attempts; attempt++) {
            if (attempt > 0) metrics.publicationRetries.increment();
            var layout = fresh();
            boolean needed;
            try {
                needed = admission.check(layout);
            } catch (IOException rejected) {
                // An earlier attempt with an unknown outcome may be what changed the layout.
                var landed = metadata.find(shard, event.id());
                if (landed.isPresent()) return landed.getAsLong();
                throw rejected;
            }
            if (!needed) return layout.generation();
            OptionalLong landed;
            long appending = System.nanoTime();
            try {
                landed = metadata.append(shard, layout.generation(), event, guard);
            } catch (MetaStore.LeaseLost lost) {
                throw lost;
            } catch (IOException ambiguous) {
                // Retrying is safe: the event's marker makes a second landing impossible.
                unknown = ambiguous;
                landed = OptionalLong.empty();
            }
            if (landed.isPresent()) {
                metrics.publications.increment();
                // Landing at the expected generation proves the head was exactly this layout's when the append ran.
                if (shared && landed.getAsLong() == layout.generation() + 1) {
                    try { entry.published(layout.apply(event), appending); }
                    catch (IllegalArgumentException invalid) { /* the next head read rebuilds it */ }
                }
                return landed.getAsLong();
            }
            pause(ThreadLocalRandom.current().nextLong(1L, Math.min(100, 4 + 4L * attempt)));
        }
        throw new IOException("Layout publication contention for " + shard, unknown);
    }

    /** This client stops using the layout entry. */
    void close() { entry.release(this); }

    private static void pause(long millis) throws IOException {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted while publishing a layout event", interrupted);
        }
    }
}
