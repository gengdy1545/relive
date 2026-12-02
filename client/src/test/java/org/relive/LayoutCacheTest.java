package org.relive;

import org.junit.Before;
import org.junit.Test;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.Assert.*;

/**
 * The process-wide layout cache: whole-layout replacement from a head read, ages from the head read's start, catch-up
 * through events or a checkpoint, coalesced refreshes, and dependencies. A fold of the log from generation zero is the
 * reference every installed layout is compared with.
 */
public class LayoutCacheTest {
    private static final long MINUTE = TimeUnit.MINUTES.toNanos(1);
    private final AtomicBoolean headFails = new AtomicBoolean();
    private volatile java.util.concurrent.CountDownLatch headGate;
    private MemoryMetaStore store;
    private MetaStore.Shard shard;
    private UUID storage;
    private final List<Object> users = new ArrayList<>();
    private final List<Runnable> releases = new ArrayList<>();

    @Before public void initialize() throws IOException {
        store = new MemoryMetaStore() {
            @Override public ShardHead head(Shard target) {
                var gate = headGate;
                if (gate != null) {
                    try { gate.await(); } catch (InterruptedException interrupted) { throw new IllegalStateException(interrupted); }
                }
                if (headFails.get()) throw new IllegalStateException("injected head failure");
                return super.head(target);
            }
        };
        storage = UUID.randomUUID();
        store.initialize(new MetaStore.IndexCatalog("demo", storage, List.of("a", "b")));
        shard = new MetaStore.Shard("demo", "a");
    }

    private LayoutCache.Entry entry(long refreshNanos) { return entry(new Object(), refreshNanos); }

    private LayoutCache.Entry entry(Object user, long refreshNanos) {
        users.add(user);
        var entry = LayoutCache.acquire(new LayoutCache.Scope(store, "demo", storage, "a"), shard, user, store, IoExecutor.POOL, refreshNanos);
        releases.add(() -> entry.release(user));
        return entry;
    }

    @org.junit.After public void release() { releases.forEach(Runnable::run); }

    private Layout reference() throws IOException {
        var layout = Layout.EMPTY;
        for (var event : store.events(shard, 0, store.head(shard).generation())) layout = layout.apply(event);
        return layout;
    }

    private static final String OWNER = "client-test";

    private UUID ready() {
        var segment = UUID.randomUUID();
        store.land(shard, new LayoutEvent.Ready(UUID.randomUUID(), segment, OWNER, System.currentTimeMillis()));
        return segment;
    }

    /** Activates {@code next}, sealing {@code previous} with one row if it is not null; returns the event's generation. */
    private long rotate(UUID previous, UUID next) {
        var sealed = previous == null ? List.<LayoutEvent.Sealed>of()
                : List.of(new LayoutEvent.Sealed(previous, SegmentFormat.HEADER_BYTES + 64, 1, 3, 3, "0001", "0001"));
        return store.land(shard, new LayoutEvent.Rotate(UUID.randomUUID(), OWNER, sealed, next, System.currentTimeMillis()));
    }

    private Layout.Run run(int level) {
        return new Layout.Run(UUID.randomUUID(), level, 100, 1, "0001", "0001", 3, 3);
    }

    @Test public void aCachedLayoutIsReusedWithinItsAgeAndReplacedWholeAfterIt() throws IOException {
        var first = ready();
        rotate(null, first);
        var entry = entry(0);
        var snapshot = entry.atLeast(0, MINUTE);
        assertEquals(reference().lines(), snapshot.layout.lines());
        long heads = store.heads;
        assertSame(snapshot, entry.atLeast(0, MINUTE));
        assertEquals("a young cached layout costs no head read", heads, store.heads);
        var second = ready();
        rotate(first, second);
        var replaced = entry.atLeast(0, 0);
        assertEquals(heads + 1, store.heads);
        assertEquals(reference().lines(), replaced.layout.lines());
        assertEquals(Layout.State.SEALED, replaced.layout.segment(first).state());
        // The query that took the first snapshot still sees its own, unchanged layout.
        assertEquals(Layout.State.ACTIVE, snapshot.layout.segment(first).state());
    }

    @Test public void freshReadsUseOnlyAHeadReadThatStartedAfterThem() throws IOException {
        var entry = entry(0);
        long before = System.nanoTime();
        var snapshot = entry.fresh(before);
        assertTrue(snapshot.headStarted >= before);
        long heads = store.heads;
        // A snapshot whose head read started before the call is not fresh for it.
        var again = entry.fresh(System.nanoTime());
        assertEquals(heads + 1, store.heads);
        assertTrue(again.headStarted > snapshot.headStarted);
        // A call that began before the latest head read reuses it.
        assertSame(again, entry.fresh(before));
    }

    @Test public void concurrentFreshReadsShareHeadReads() throws Exception {
        var user = new Object();
        var shared = LayoutCache.acquire(new LayoutCache.Scope(store, "demo", storage, "a"), shard, user, new MemoryMetaStore() {
            @Override public synchronized ShardHead head(Shard target) {
                try { Thread.sleep(30); } catch (InterruptedException interrupted) { throw new IllegalStateException(interrupted); }
                return store.head(target);
            }
            @Override public synchronized List<LayoutEvent> events(Shard target, long after, long through) throws IOException {
                return store.events(target, after, through);
            }
        }, IoExecutor.POOL, 0);
        releases.add(() -> shared.release(user));
        var pool = Executors.newFixedThreadPool(16);
        try {
            var calls = new ArrayList<java.util.concurrent.Future<LayoutCache.Snapshot>>();
            for (int i = 0; i < 64; i++) calls.add(pool.submit(() -> shared.fresh(System.nanoTime())));
            for (var call : calls) call.get();
        } finally {
            pool.shutdownNow();
        }
        long refreshes = shared.counters.refreshes.sum();
        assertTrue("64 fresh reads used " + refreshes + " head reads", refreshes <= 16);
        assertTrue(shared.counters.coalescedWaits.sum() + shared.counters.freshWaits.sum() == 64);
    }

    @Test public void aSatisfiedDependencyNeedsNoHeadRead() throws IOException {
        var segment = ready();
        long activation = rotate(null, segment);
        var entry = entry(0);
        entry.atLeast(0, MINUTE);
        long heads = store.heads;
        var snapshot = entry.atLeast(activation, MINUTE);
        assertEquals(heads, store.heads);
        assertTrue(snapshot.layout.segment(segment).active());
        assertEquals(1, entry.counters.dependencyHits.sum());
    }

    @Test public void aDependencyBeyondTheCacheCatchesUpThroughEveryEventSinceIt() throws IOException {
        var first = ready();
        rotate(null, first);
        var entry = entry(0);
        var stale = entry.atLeast(0, MINUTE);
        // Between refreshes: a READY spare, its activation sealing the first segment, a flush and a lower.
        var second = ready();
        long activation = rotate(first, second);
        var l0 = run(0);
        store.land(shard, new LayoutEvent.Flush(UUID.randomUUID(), UUID.randomUUID(), List.of(first), List.of(l0), 1));
        store.land(shard, new LayoutEvent.Lower(UUID.randomUUID(), UUID.randomUUID(), List.of(l0.id()), List.of(), List.of(run(1)), 2));
        var caught = entry.atLeast(activation, MINUTE);
        assertEquals(1, entry.counters.catchUps.sum());
        assertEquals(reference().lines(), caught.layout.lines());
        assertNull("the flushed segment is gone, not stitched from the old layout", caught.layout.segment(first));
        assertTrue(caught.layout.segment(second).active());
        assertEquals(1, caught.layout.level1().size());
        assertEquals(0, caught.layout.level0().size());
        assertTrue(stale.layout.segment(first).active());
    }

    @Test public void aDependencyTheShardNeverReachedFails() throws IOException {
        var entry = entry(0);
        try {
            entry.atLeast(5, MINUTE);
            fail("generation 5 does not exist");
        } catch (IOException expected) {
            assertTrue(expected.getMessage().contains("another index or shard"));
        }
    }

    @Test public void eventsRemovedAfterACheckpointAreRecoveredFromIt() throws IOException {
        var previous = (UUID) null;
        for (int i = 0; i < 5; i++) {
            var next = ready();
            rotate(previous, next);
            previous = next;
        }
        store.writeCheckpoint(shard, reference());
        store.removeEvents(shard, store.generation(shard));
        var next = ready();
        rotate(previous, next);
        var entry = entry(0);
        var snapshot = entry.atLeast(0, MINUTE);
        assertEquals(store.generation(shard), snapshot.generation());
        assertEquals(1, entry.counters.gapRecoveries.sum());
        assertEquals(1, entry.counters.checkpointLoads.sum());
        assertTrue(snapshot.layout.segment(next).active());
        assertEquals(Layout.State.SEALED, snapshot.layout.segment(previous).state());
    }

    @Test public void aLateRefreshOfAnOlderGenerationNeverReplacesANewerLayout() throws IOException {
        var entry = entry(0);
        var segment = ready();
        rotate(null, segment);
        var newer = entry.atLeast(0, 0);
        var older = Layout.EMPTY.apply(store.events(shard, 0, 1).get(0));
        // Its head read began before the installed one's: nothing changes.
        assertSame(newer, entry.install(older, newer.headStarted - 1));
        // It began later: the installed, newer layout is kept and counts its age from the later start, because every
        // event that landed before that start is in the newer layout too.
        long later = System.nanoTime();
        var kept = entry.install(older, later);
        assertSame(newer.layout, kept.layout);
        assertEquals(later, kept.headStarted);
        assertEquals(2, entry.counters.staleDiscarded.sum());
    }

    @Test public void aSameGenerationRefreshRenewsTheAgeAndKeepsTheLayoutObject() throws IOException {
        var entry = entry(0);
        rotate(null, ready());
        var first = entry.atLeast(0, 0);
        var renewed = entry.atLeast(0, 0);
        assertSame("the file index built for the layout survives", first.layout, renewed.layout);
        assertTrue(renewed.headStarted > first.headStarted);
    }

    @Test public void refreshFailuresAreReportedAndNeverServeAnExpiredLayout() throws Exception {
        var entry = entry(0);
        entry.atLeast(0, MINUTE);
        headFails.set(true);
        assertNotNull("a young layout is still served", entry.atLeast(0, MINUTE));
        Thread.sleep(5);
        try {
            entry.atLeast(0, TimeUnit.MILLISECONDS.toNanos(1));
            fail("an expired layout must be refreshed");
        } catch (IOException | RuntimeException expected) { /* ok */ }
        try {
            entry.fresh(System.nanoTime());
            fail("a fresh read needs a head read");
        } catch (IOException | RuntimeException expected) { /* ok */ }
        assertTrue(entry.counters.refreshFailures.sum() >= 2);
        var stats = entry.stats();
        assertTrue((double) stats.get("failing_ms") >= 0);
        assertNotNull(stats.get("last_failure"));
        headFails.set(false);
        assertNotNull(entry.atLeast(0, 0));
        assertEquals(0.0, (double) entry.stats().get("failing_ms"), 0);
    }

    private static void await(String what, java.util.function.BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) fail("Timed out waiting for " + what);
            Thread.sleep(5);
        }
    }

    @Test public void aLayoutPastHalfItsAgeIsServedWhileOneBackgroundRefreshRenewsIt() throws Exception {
        var first = ready();
        rotate(null, first);
        var entry = entry(0);
        var old = entry.atLeast(0, MINUTE);
        Thread.sleep(30);
        long limit = TimeUnit.MILLISECONDS.toNanos(50);
        // The layout changed meanwhile; a read within its limit still takes the cached one, without waiting.
        rotate(first, ready());
        var served = entry.atLeast(0, limit);
        assertSame(old, served);
        assertEquals(1, entry.counters.backgroundRefreshes.sum());
        await("the background refresh", () -> entry.current() != old);
        assertEquals(reference().lines(), entry.current().layout.lines());
        long heads = store.heads;
        assertSame("the renewed layout is young again", entry.current(), entry.atLeast(0, limit));
        assertEquals(heads, store.heads);
        assertEquals("a young layout starts no refresh", 1, entry.counters.backgroundRefreshes.sum());
    }

    @Test public void aBackgroundRefreshFailureFailsNoReadAndAnExpiredLayoutIsNeverServed() throws Exception {
        var entry = entry(0);
        var old = entry.atLeast(0, MINUTE);
        Thread.sleep(30);
        headFails.set(true);
        long limit = TimeUnit.MILLISECONDS.toNanos(60);
        assertSame("a read within the limit takes the cached layout", old, entry.atLeast(0, limit));
        await("the failed background refresh", () -> entry.counters.backgroundFailures.sum() == 1);
        assertSame("and keeps taking it, starting another background refresh", old, entry.atLeast(0, limit));
        await("the second failed background refresh", () -> entry.counters.backgroundFailures.sum() == 2);
        Thread.sleep(40);
        try {
            entry.atLeast(0, limit);
            fail("a layout older than the read's limit is never served, even while refreshes fail");
        } catch (IOException | RuntimeException expected) { /* ok */ }
        headFails.set(false);
        var renewed = entry.atLeast(0, limit);
        assertTrue(renewed.ageNanos(System.nanoTime()) <= limit);
        assertEquals(2L, entry.stats().get("background_refreshes"));
        assertEquals(2L, entry.stats().get("background_failures"));
    }

    @Test public void aBackgroundRefreshNeverQueuesBehindARunningOne() throws Exception {
        var entry = entry(0);
        var old = entry.atLeast(0, MINUTE);
        Thread.sleep(20);
        var gate = new java.util.concurrent.CountDownLatch(1);
        headGate = gate;
        try {
            long limit = TimeUnit.MILLISECONDS.toNanos(30);
            long refreshes = entry.counters.refreshes.sum();
            for (int i = 0; i < 5; i++) assertSame(old, entry.atLeast(0, limit));
            assertEquals("one background refresh while it runs", 1, entry.counters.backgroundRefreshes.sum());
            await("the background refresh to start", () -> entry.counters.refreshes.sum() == refreshes + 1);
        } finally {
            headGate = null;
            gate.countDown();
        }
        await("the background refresh", () -> entry.current() != old);
        assertEquals(1, entry.counters.backgroundRefreshes.sum());
    }

    @Test public void entriesAreScopedByStorageAndShardAndEndWithTheirLastUser() {
        var a = new Object();
        var b = new Object();
        var first = entry(a, 0);
        assertSame(first, entry(b, 0));
        var other = LayoutCache.acquire(new LayoutCache.Scope(store, "demo", UUID.randomUUID(), "a"), shard, new Object(), store,
                IoExecutor.POOL, 0);
        assertNotSame("another incarnation of the index", first, other);
        var otherShard = LayoutCache.acquire(new LayoutCache.Scope(store, "demo", storage, "b"), new MetaStore.Shard("demo", "b"),
                new Object(), store, IoExecutor.POOL, 0);
        assertNotSame(first, otherShard);
        first.release(a);
        assertSame("one user is left", first, entry(new Object(), 0));
    }

    @Test public void periodicRefreshesKeepTheLayoutYoungUntilTheLastUserLeaves() throws Exception {
        var user = new Object();
        var entry = entry(user, TimeUnit.MILLISECONDS.toNanos(20));
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (entry.counters.periodicRefreshes.sum() < 3) {
            if (System.nanoTime() > deadline) fail("no periodic refresh");
            Thread.sleep(10);
        }
        for (var registered : users) entry.release(registered);
        Thread.sleep(100);
        long after = entry.counters.periodicRefreshes.sum();
        Thread.sleep(200);
        assertEquals("a released entry stops refreshing", after, entry.counters.periodicRefreshes.sum());
    }

    @Test public void heldSnapshotsAreCountedUntilTheirQueriesEnd() throws IOException {
        var entry = entry(0);
        var old = entry.atLeast(0, 0);
        entry.hold(old);
        rotate(null, ready());
        entry.atLeast(0, 0);
        assertEquals(1, entry.stats().get("held_older_layouts"));
        entry.unhold(old);
        assertEquals(0, entry.stats().get("held_older_layouts"));
    }

    @Test public void aConfirmedPublicationInstallsItsLayoutWithoutAHeadRead() throws IOException {
        var reader = new LayoutReader(store, shard, 3, IoExecutor.POOL, new ClientMetrics(),
                new LayoutCache.Scope(store, "demo", storage, "a"), 0);
        try {
            var entry = reader.entry();
            reader.fresh();
            var segment = UUID.randomUUID();
            long generation = reader.publish(new LayoutEvent.Ready(UUID.randomUUID(), segment, OWNER, 1), null, layout -> true);
            long heads = store.heads;
            var snapshot = entry.atLeast(generation, MINUTE);
            assertEquals(heads, store.heads);
            assertTrue(snapshot.layout.segment(segment).ready());
            assertEquals(1, entry.counters.published.sum());
        } finally {
            reader.close();
        }
    }

    @Test public void theBudgetDropsTheLeastRecentlyUsedOtherLayoutAndARefreshRestoresIt() throws IOException {
        LayoutCache.resetBudget(1);
        try {
            var other = new MetaStore.Shard("demo", "b");
            var first = entry(0);
            rotate(null, ready());
            var kept = first.atLeast(0, MINUTE);
            var user = new Object();
            var second = LayoutCache.acquire(new LayoutCache.Scope(store, "demo", storage, "b"), other, user, store, IoExecutor.POOL, 0);
            releases.add(() -> second.release(user));
            long evictions = (long) LayoutCache.totals().get("cap_evictions");
            second.atLeast(0, MINUTE);
            assertNull("the least recently used other layout was dropped", first.current());
            assertTrue((long) LayoutCache.totals().get("cap_evictions") > evictions);
            assertNotNull("the entry that installed keeps its layout", second.current());
            long heads = store.heads, cold = first.counters.coldStarts.sum();
            var restored = first.atLeast(0, MINUTE);
            assertEquals(heads + 1, store.heads);
            assertEquals(kept.layout.lines(), restored.layout.lines());
            assertEquals(cold + 1, first.counters.coldStarts.sum());
            // A layout that a running read holds is not dropped.
            first.hold(restored);
            second.atLeast(0, 0);
            assertSame(restored, first.current());
            first.unhold(restored);
        } finally {
            LayoutCache.resetBudget(1L << 30);
        }
    }
}
