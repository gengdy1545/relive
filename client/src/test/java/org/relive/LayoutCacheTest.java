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
 * through events or a checkpoint, and coalesced refreshes. A fold of the log from generation zero is the
 * reference every installed layout is compared with.
 */
public class LayoutCacheTest {
    private static final long MAX_AGE = TimeUnit.MILLISECONDS.toNanos(MetaStore.LAYOUT_MAX_AGE_MS);
    private final AtomicBoolean headFails = new AtomicBoolean();
    private MemoryMetaStore store;
    private MetaStore.Shard shard;
    /** The production timing bounds; this class pins the real protocol. */
    private UUID storage;
    private final List<Object> users = new ArrayList<>();
    private final List<Runnable> releases = new ArrayList<>();

    @Before public void initialize() throws IOException {
        store = new MemoryMetaStore() {
            @Override public ShardHead head(Shard target) {
                if (headFails.get()) throw new IllegalStateException("injected head failure");
                return super.head(target);
            }
        };
        storage = UUID.randomUUID();
        store.initialize(new MetaStore.IndexCatalog("demo", storage, List.of("a", "b")));
        shard = new MetaStore.Shard("demo", "a");
    }

    private LayoutCache.Entry entry() { return entry(new Object()); }

    private LayoutCache.Entry entry(Object user) {
        users.add(user);
        var entry = LayoutCache.acquire(new LayoutCache.Scope(store, "demo", storage, "a"), shard, user, store, IoExecutor.POOL);
        releases.add(() -> entry.release(user));
        return entry;
    }

    private LayoutCache.Entry controlledEntry(java.util.concurrent.Executor executor) {
        var user = new Object();
        var entry = LayoutCache.acquire(new LayoutCache.Scope(new Object(), "demo", storage, "a"), shard, user, store, executor);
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

    @Test public void cachedReadsAcceptTheExactAgeLimitButRejectOlderLayoutsAfterRefreshFailure() throws IOException {
        headFails.set(true);
        var entry = entry();
        long now = System.nanoTime();
        var old = entry.install(Layout.EMPTY, now - MAX_AGE);
        assertSame(old, entry.cached(now - 1));
        assertSame("the exact age limit is admissible", old, entry.cached(now));
        assertThrows(RuntimeException.class, () -> entry.cached(now + 1));
        assertSame("failure never substitutes another layout", old, entry.current());
        assertEquals(2, entry.counters.cachedHits.sum());
        assertEquals(1, entry.counters.expiredRefreshes.sum());
    }

    @Test public void pastHalfTheAgeStartsOneBackgroundRefreshWithoutWaitingOrQueueing() throws Exception {
        var tasks = new java.util.concurrent.LinkedBlockingQueue<Runnable>();
        var entry = controlledEntry(tasks::add);
        long now = System.nanoTime();
        var old = entry.install(Layout.EMPTY, now - MAX_AGE / 2);
        assertSame(old, entry.cached(now));
        assertTrue("half the age does not yet trigger renewal", tasks.isEmpty());
        assertSame(old, entry.cached(now + 1));
        for (int i = 0; i < 10; i++) assertSame(old, entry.cached(now + 2));
        assertEquals(1, tasks.size());
        assertEquals(1, entry.counters.backgroundRefreshes.sum());
        tasks.remove().run();
        assertTrue("cached reads did not queue a second refresh", tasks.isEmpty());
        assertEquals(1, store.heads);
        assertSame(old.layout, entry.current().layout);
        assertTrue(entry.current().headStarted > old.headStarted);
    }

    @Test public void aYoungLayoutSurvivesBackgroundFailureButAColdReadFails() throws Exception {
        var tasks = new java.util.concurrent.LinkedBlockingQueue<Runnable>();
        var entry = controlledEntry(tasks::add);
        long now = System.nanoTime();
        var old = entry.install(Layout.EMPTY, now - MAX_AGE / 2 - 1);
        headFails.set(true);
        assertSame(old, entry.cached(now));
        tasks.remove().run();
        assertEquals(1, entry.counters.backgroundFailures.sum());
        assertSame(old, entry.cached(now));
        tasks.remove().run();
        assertEquals(2, entry.counters.backgroundFailures.sum());
        assertSame(old, entry.current());
        var cold = entry();
        assertThrows(RuntimeException.class, () -> cold.cached(System.nanoTime()));
        assertNull(cold.current());
    }

    @Test public void anAbsentSegmentUsesTheLatestInstalledAbsenceAndKeepsThatBound() throws IOException {
        var entry = entry();
        var first = entry.fresh(System.nanoTime());
        var latestAbsence = entry.fresh(System.nanoTime());
        assertTrue(latestAbsence.headStarted > first.headStarted);
        var segment = ready();
        var appeared = entry.fresh(System.nanoTime());
        assertEquals(latestAbsence.headStarted, appeared.absentAt(segment).orElseThrow());
        var sameGeneration = entry.fresh(System.nanoTime());
        assertSame(appeared.layout, sameGeneration.layout);
        assertEquals(latestAbsence.headStarted, sameGeneration.absentAt(segment).orElseThrow());
        rotate(null, segment);
        var active = entry.fresh(System.nanoTime());
        assertEquals(latestAbsence.headStarted, active.absentAt(segment).orElseThrow());
        var oldHead = entry.install(latestAbsence.layout, System.nanoTime());
        assertEquals("older-generation renewal cannot move the registration bound", latestAbsence.headStarted,
                oldHead.absentAt(segment).orElseThrow());
    }

    @Test public void aColdLoadNeverInventsAnAbsenceBound() throws IOException {
        var segment = ready();
        var entry = entry();
        var loaded = entry.cached(System.nanoTime());
        assertTrue(loaded.absentAt(segment).isEmpty());
        assertTrue(entry.fresh(System.nanoTime()).absentAt(segment).isEmpty());
    }

    @Test public void checkpointRebuildingDoesNotInventBoundsForNewSegments() throws IOException {
        var entry = entry();
        entry.fresh(System.nanoTime());
        var known = ready();
        var observed = entry.fresh(System.nanoTime());
        long bound = observed.absentAt(known).orElseThrow();
        var unknown = ready();
        store.writeCheckpoint(shard, reference());
        store.removeEvents(shard, store.generation(shard));
        var rebuilt = entry.fresh(System.nanoTime());
        assertEquals(1, entry.counters.checkpointLoads.sum());
        assertEquals(bound, rebuilt.absentAt(known).orElseThrow());
        assertTrue(rebuilt.absentAt(unknown).isEmpty());
        assertTrue(entry.fresh(System.nanoTime()).absentAt(unknown).isEmpty());
    }

    @Test public void eachReadRefreshesTheLayoutAndReplacesItWhole() throws IOException {
        var first = ready();
        rotate(null, first);
        var entry = entry();
        var snapshot = entry.fresh(System.nanoTime());
        assertEquals(reference().lines(), snapshot.layout.lines());
        long heads = store.heads;
        var second = ready();
        rotate(first, second);
        var replaced = entry.fresh(System.nanoTime());
        assertEquals(heads + 1, store.heads);
        assertEquals(reference().lines(), replaced.layout.lines());
        assertEquals(Layout.State.SEALED, replaced.layout.segment(first).state());
        // The query that took the first snapshot still sees its own, unchanged layout.
        assertEquals(Layout.State.ACTIVE, snapshot.layout.segment(first).state());
    }

    @Test public void freshReadsUseOnlyAHeadReadThatStartedAfterThem() throws IOException {
        var entry = entry();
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
        }, IoExecutor.POOL);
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

    @Test public void aFreshReadCatchesUpThroughEveryEventSinceTheCachedLayout() throws IOException {
        var first = ready();
        rotate(null, first);
        var entry = entry();
        var stale = entry.fresh(System.nanoTime());
        // Between refreshes: a READY spare, its activation sealing the first segment, a flush and a lower.
        var second = ready();
        rotate(first, second);
        var l0 = run(0);
        store.land(shard, new LayoutEvent.Flush(UUID.randomUUID(), UUID.randomUUID(), List.of(first), List.of(l0), 1));
        store.land(shard, new LayoutEvent.Lower(UUID.randomUUID(), UUID.randomUUID(), List.of(l0.id()), List.of(), List.of(run(1)), 2));
        var caught = entry.fresh(System.nanoTime());
        assertEquals(reference().lines(), caught.layout.lines());
        assertNull("the flushed segment is gone, not stitched from the old layout", caught.layout.segment(first));
        assertTrue(caught.layout.segment(second).active());
        assertEquals(1, caught.layout.level1().size());
        assertEquals(0, caught.layout.level0().size());
        assertTrue(stale.layout.segment(first).active());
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
        var entry = entry();
        var snapshot = entry.fresh(System.nanoTime());
        assertEquals(store.generation(shard), snapshot.generation());
        assertEquals(1, entry.counters.gapRecoveries.sum());
        assertEquals(1, entry.counters.checkpointLoads.sum());
        assertTrue(snapshot.layout.segment(next).active());
        assertEquals(Layout.State.SEALED, snapshot.layout.segment(previous).state());
    }

    @Test public void aLateRefreshOfAnOlderGenerationNeverReplacesANewerLayout() throws IOException {
        var entry = entry();
        var segment = ready();
        rotate(null, segment);
        var newer = entry.fresh(System.nanoTime());
        var older = Layout.EMPTY.apply(store.events(shard, 0, 1).get(0));
        // Its head read began before the installed one's: nothing changes.
        assertSame(newer, entry.install(older, newer.headStarted - 1));
        // An authoritative observation that began later proves a complete prefix through its generation.
        // The installed layout includes that prefix and more, so the observation also bounds its age.
        long later = System.nanoTime();
        var kept = entry.install(older, later);
        assertSame(newer.layout, kept.layout);
        assertEquals(later, kept.headStarted);
        assertEquals(2, entry.counters.staleDiscarded.sum());
    }

    @Test public void aSameGenerationRefreshRenewsTheAgeAndKeepsTheLayoutObject() throws IOException {
        var entry = entry();
        rotate(null, ready());
        var first = entry.fresh(System.nanoTime());
        var renewed = entry.fresh(System.nanoTime());
        assertSame("the file index built for the layout survives", first.layout, renewed.layout);
        assertTrue(renewed.headStarted > first.headStarted);
    }

    @Test public void anOlderHeadObservationCanRenewANewerPublicationButNotPastItsOwnStart() throws Exception {
        var appendEntered = new java.util.concurrent.CountDownLatch(1);
        var releaseAppend = new java.util.concurrent.CountDownLatch(1);
        var headRead = new java.util.concurrent.CountDownLatch(1);
        var releaseHead = new java.util.concurrent.CountDownLatch(1);
        var delayHead = new AtomicBoolean();
        var delayed = new MemoryMetaStore() {
            @Override public ShardHead head(Shard target) {
                var result = super.head(target);
                if (delayHead.compareAndSet(true, false)) {
                    headRead.countDown();
                    try { assertTrue(releaseHead.await(5, TimeUnit.SECONDS)); }
                    catch (InterruptedException interrupted) { throw new AssertionError(interrupted); }
                }
                return result;
            }

            @Override public java.util.Optional<AppendResult> append(Shard target, long expected, LayoutEvent event, Lease guard)
                    throws IOException {
                appendEntered.countDown();
                try { assertTrue(releaseAppend.await(5, TimeUnit.SECONDS)); }
                catch (InterruptedException interrupted) { throw new AssertionError(interrupted); }
                return super.append(target, expected, event, guard);
            }
        };
        delayed.initialize(new MetaStore.IndexCatalog("demo", storage, List.of("a")));
        var reader = new LayoutReader(delayed, shard, 3, IoExecutor.POOL, new ClientMetrics(),
                new LayoutCache.Scope(delayed, "demo", storage, "a"));
        var pool = Executors.newSingleThreadExecutor();
        try {
            var event = new LayoutEvent.Ready(UUID.randomUUID(), UUID.randomUUID(), OWNER, 1);
            var publishing = pool.submit(() -> reader.publish(event, null, layout -> true));
            assertTrue(appendEntered.await(5, TimeUnit.SECONDS));
            // The head observes g=0 after the append started, but its response waits until g=1 is installed.
            delayHead.set(true);
            var refreshing = reader.entry().refresh();
            assertTrue(headRead.await(5, TimeUnit.SECONDS));
            releaseAppend.countDown();
            assertEquals(1L, (long) publishing.get(5, TimeUnit.SECONDS));
            var published = reader.entry().current();
            var later = new LayoutEvent.Ready(UUID.randomUUID(), UUID.randomUUID(), "another-writer", 1);
            assertEquals(2, delayed.land(shard, later));
            long queryStarted = System.nanoTime();
            releaseHead.countDown();
            var renewed = refreshing.get(5, TimeUnit.SECONDS);
            assertSame(published.layout, renewed.layout);
            assertEquals(published.absentAt(event.segment()), renewed.absentAt(event.segment()));
            assertTrue(renewed.headStarted > published.headStarted);
            assertTrue("response completion does not renew the age", renewed.headStarted < queryStarted);
            var read = reader.entry().fresh(queryStarted);
            assertEquals(2, read.generation());
            assertNotNull(read.layout.segment(later.segment()));
        } finally {
            releaseAppend.countDown();
            releaseHead.countDown();
            pool.shutdownNow();
            reader.close();
        }
    }

    @Test public void refreshFailuresAreReportedAndNeverServeTheEarlierLayout() throws IOException {
        var entry = entry();
        var old = entry.fresh(System.nanoTime());
        headFails.set(true);
        try {
            entry.fresh(System.nanoTime());
            fail("a read needs a head observation that started after it");
        } catch (IOException | RuntimeException expected) { /* ok */ }
        assertSame(old, entry.current());
        assertEquals(1, entry.counters.refreshFailures.sum());
        var stats = entry.stats();
        assertTrue((double) stats.get("failing_ms") >= 0);
        assertNotNull(stats.get("last_failure"));
        headFails.set(false);
        assertNotNull(entry.fresh(System.nanoTime()));
        assertEquals(0.0, (double) entry.stats().get("failing_ms"), 0);
    }

    @Test public void delayedEventsNeverRenewTheHeadObservation() throws Exception {
        ready();
        var eventsRead = new java.util.concurrent.CountDownLatch(1);
        var releaseEvents = new java.util.concurrent.CountDownLatch(1);
        var delayEvents = new AtomicBoolean(true);
        var delayed = new MemoryMetaStore() {
            @Override public ShardHead head(Shard target) { return store.head(target); }

            @Override public List<LayoutEvent> events(Shard target, long after, long through) throws IOException {
                var result = store.events(target, after, through);
                if (delayEvents.compareAndSet(true, false)) {
                    eventsRead.countDown();
                    try { assertTrue(releaseEvents.await(5, TimeUnit.SECONDS)); }
                    catch (InterruptedException interrupted) { throw new AssertionError(interrupted); }
                }
                return result;
            }
        };
        var reader = new LayoutReader(delayed, shard, 3, IoExecutor.POOL, new ClientMetrics(),
                new LayoutCache.Scope(delayed, "demo", storage, "a"));
        try {
            var refreshing = reader.entry().refresh();
            assertTrue(eventsRead.await(5, TimeUnit.SECONDS));
            var later = ready();
            long queryStarted = System.nanoTime();
            releaseEvents.countDown();
            var old = refreshing.get(5, TimeUnit.SECONDS);
            assertEquals(1, old.generation());
            assertTrue(old.headStarted < queryStarted);
            var read = reader.entry().fresh(queryStarted);
            assertEquals(2, read.generation());
            assertNotNull(read.layout.segment(later));
        } finally {
            releaseEvents.countDown();
            reader.close();
        }
    }

    @Test public void entriesAreScopedByStorageAndShardAndEndWithTheirLastUser() {
        var a = new Object();
        var b = new Object();
        var first = entry(a);
        assertSame(first, entry(b));
        var otherUser = new Object();
        var other = LayoutCache.acquire(new LayoutCache.Scope(store, "demo", UUID.randomUUID(), "a"), shard, otherUser, store,
                IoExecutor.POOL);
        releases.add(() -> other.release(otherUser));
        assertNotSame("another incarnation of the index", first, other);
        var shardUser = new Object();
        var otherShard = LayoutCache.acquire(new LayoutCache.Scope(store, "demo", storage, "b"), new MetaStore.Shard("demo", "b"),
                shardUser, store, IoExecutor.POOL);
        releases.add(() -> otherShard.release(shardUser));
        assertNotSame(first, otherShard);
        first.release(a);
        assertSame("one user is left", first, entry(new Object()));
    }

    @Test public void periodicRefreshesKeepTheLayoutYoungUntilTheLastUserLeaves() throws Exception {
        var user = new Object();
        var entry = entry(user);
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (entry.counters.periodicRefreshes.sum() < 1) {
            if (System.nanoTime() > deadline) fail("no periodic refresh");
            Thread.sleep(10);
        }
        for (var registered : users) entry.release(registered);
        Thread.sleep(100);
        long after = entry.counters.periodicRefreshes.sum();
        Thread.sleep(3_100);
        assertEquals("a released entry stops refreshing", after, entry.counters.periodicRefreshes.sum());
    }

    @Test public void heldSnapshotsAreCountedUntilTheirQueriesEnd() throws IOException {
        var entry = entry();
        var old = entry.fresh(System.nanoTime());
        entry.hold(old);
        rotate(null, ready());
        entry.fresh(System.nanoTime());
        assertEquals(1, entry.stats().get("held_older_layouts"));
        entry.unhold(old);
        assertEquals(0, entry.stats().get("held_older_layouts"));
    }

    @Test public void aDirectPublicationInstallsItsLayoutWithoutAnotherHeadRead() throws IOException {
        var reader = new LayoutReader(store, shard, 3, IoExecutor.POOL, new ClientMetrics(),
                new LayoutCache.Scope(store, "demo", storage, "a"));
        try {
            var entry = reader.entry();
            var segment = UUID.randomUUID();
            long since = System.nanoTime();
            long generation = reader.publish(new LayoutEvent.Ready(UUID.randomUUID(), segment, OWNER, 1), null, layout -> true);
            long heads = store.heads;
            var snapshot = entry.fresh(since);
            assertEquals(heads, store.heads);
            assertEquals(generation, snapshot.generation());
            assertTrue(snapshot.layout.segment(segment).ready());
            assertTrue(snapshot.absentAt(segment).orElseThrow() < snapshot.headStarted);
            assertEquals(1, entry.counters.published.sum());
        } finally {
            reader.close();
        }
    }

    @Test public void aMarkerForALateEarlierAttemptNeverInstallsOrRenewsItsLayout() throws IOException {
        ready();
        long base = store.generation(shard);
        var event = new LayoutEvent.Ready(UUID.randomUUID(), UUID.randomUUID(), OWNER, 1);
        var other = new LayoutEvent.Ready(UUID.randomUUID(), UUID.randomUUID(), "another-writer", 1);
        store.inject(MemoryMetaStore.Fault.UNKNOWN_NOT_APPLIED);
        var reader = new LayoutReader(store, shard, 3, IoExecutor.POOL, new ClientMetrics(),
                new LayoutCache.Scope(store, "demo", storage, "a"));
        try {
            var admissions = new java.util.concurrent.atomic.AtomicInteger();
            long[] queryStarted = {0};
            var entry = reader.entry();
            long landed = reader.publish(event, null, layout -> {
                assertEquals(base, layout.generation());
                if (admissions.incrementAndGet() == 2) {
                    // Retry 2 read head g; the timed-out first request now lands at g+1, then another writer at g+2.
                    assertEquals(base + 1, store.land(shard, event));
                    assertEquals(base + 2, store.land(shard, other));
                    // This query starts after g+2, but reaches the cache only after retry 2 resolves its marker.
                    queryStarted[0] = System.nanoTime();
                }
                return true;
            });
            assertEquals(2, admissions.get());
            assertEquals(2, store.appends);
            assertEquals(base + 1, landed);
            var resolved = entry.current();
            var read = entry.fresh(queryStarted[0]);
            assertEquals(base + 2, read.generation());
            assertNotNull(read.layout.segment(event.segment()));
            assertNotNull("the later publisher must be visible", read.layout.segment(other.segment()));
            assertEquals("marker resolution installed no incomplete g+1 layout", base, resolved.generation());
            assertTrue("marker resolution did not renew the earlier head observation", resolved.headStarted < queryStarted[0]);
            assertEquals(0, entry.counters.published.sum());
        } finally {
            reader.close();
        }
    }

    @Test public void theBudgetDropsTheLeastRecentlyUsedOtherLayoutAndARefreshRestoresIt() throws Exception {
        var budget = LayoutCache.class.getDeclaredField("budget");
        budget.setAccessible(true);
        long previous = budget.getLong(null);
        budget.setLong(null, 1);
        try {
            var other = new MetaStore.Shard("demo", "b");
            var first = entry();
            rotate(null, ready());
            var kept = first.fresh(System.nanoTime());
            var user = new Object();
            var second = LayoutCache.acquire(new LayoutCache.Scope(store, "demo", storage, "b"), other, user, store, IoExecutor.POOL);
            releases.add(() -> second.release(user));
            long evictions = (long) LayoutCache.totals().get("cap_evictions");
            second.fresh(System.nanoTime());
            assertNull("the least recently used other layout was dropped", first.current());
            assertTrue((long) LayoutCache.totals().get("cap_evictions") > evictions);
            assertNotNull("the entry that installed keeps its layout", second.current());
            long heads = store.heads, cold = first.counters.coldStarts.sum();
            var restored = first.fresh(System.nanoTime());
            assertEquals(heads + 1, store.heads);
            assertEquals(kept.layout.lines(), restored.layout.lines());
            assertEquals(cold + 1, first.counters.coldStarts.sum());
            // A layout that a running read holds is not dropped.
            first.hold(restored);
            second.fresh(System.nanoTime());
            assertSame(restored, first.current());
            first.unhold(restored);
        } finally {
            budget.setLong(null, previous);
        }
    }
}
