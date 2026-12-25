package org.relive;

import org.junit.Test;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import static org.junit.Assert.*;

public class ReadCacheTest {
    private static final long MIB = 1 << 20;

    private record Resource(String name, Set<String> closed) implements ReadCache.Resource {
        @Override public long weight() { return MIB; }
        @Override public void close() { closed.add(name); }
    }

    /** Pins and releases a resource of 1 MiB, then waits out the trim interval so the next release may trim. */
    private static void use(ReadCache cache, String name, Set<String> closed) throws Exception {
        cache.pin(name, Resource.class, () -> new Resource(name, closed)).close();
        Thread.sleep(60);
    }

    @Test public void idleResourcesBeyondTheBudgetAreClosed() throws Exception {
        // 7/8 of the budget, 7 MiB, holds open resources.
        var cache = new ReadCache(8 * MIB);
        var closed = ConcurrentHashMap.<String>newKeySet();
        var held = cache.pin("held", Resource.class, () -> new Resource("held", closed));
        for (int i = 0; i < 12; i++) use(cache, "r" + i, closed);
        // The pinned resource stays open; the idle ones beyond the share are closed, least recently used first.
        assertFalse(closed.contains("held"));
        assertTrue(closed.toString(), closed.containsAll(Set.of("r0", "r1", "r2", "r3", "r4", "r5")));
        assertFalse(closed.toString(), closed.contains("r11"));
        held.close();
        Thread.sleep(60);
        // Its release counts as its last use: it is closed after the resources used before that, before those after.
        var after = java.util.List.of("a", "b", "c", "d", "e", "f", "g", "h");
        for (var name : after) use(cache, name, closed);
        assertTrue("an idle resource that was pinned is closed in its turn: " + closed, closed.contains("held"));
        assertTrue(closed.toString(), closed.containsAll(Set.of("r8", "r9", "r10", "r11")));
        assertFalse(closed.toString(), closed.contains("h"));
        assertEquals("the share holds seven resources", 1 + 12 + after.size() - 7, closed.size());
    }

    private static final class TypedResource implements ReadCache.Resource {
        final String name;
        final Set<String> closed;
        volatile ReadCache.Kind kind;
        volatile long weight;

        TypedResource(String name, ReadCache.Kind kind, long weight, Set<String> closed) {
            this.name = name;
            this.kind = kind;
            this.weight = weight;
            this.closed = closed;
        }
        @Override public long weight() { return weight; }
        @Override public ReadCache.Kind kind() { return kind; }
        @Override public void close() { closed.add(name); }
    }

    @Test public void evictsSealedBeforeSstBeforeActive() throws Exception {
        var cache = new ReadCache(4 * MIB); // share = 3.5 MiB, sealedShare = 1 MiB
        var closed = ConcurrentHashMap.<String>newKeySet();
        // Touch oldest -> newest: ACTIVE, then SST, then SEALED (most recently used!).
        cache.pin("active", TypedResource.class,
                () -> new TypedResource("active", ReadCache.Kind.ACTIVE_SEGMENT, 2 * MIB, closed)).close();
        cache.pin("sst", TypedResource.class,
                () -> new TypedResource("sst", ReadCache.Kind.SST, MIB, closed)).close();
        cache.pin("sealed", TypedResource.class,
                () -> new TypedResource("sealed", ReadCache.Kind.SEALED_SEGMENT, MIB, closed)).close();
        // Total = 4 MiB > share 3.5 MiB: SEALED must be evicted FIRST despite being most recently touched!
        assertTrue("SEALED must evict first: " + closed, closed.contains("sealed"));
        assertFalse("SST must survive sealed eviction: " + closed, closed.contains("sst"));
        assertFalse("ACTIVE must survive: " + closed, closed.contains("active"));

        // Now add another 1 MiB SST -> total = 4 MiB > 3.5 MiB -> older SST evicts before ACTIVE!
        cache.pin("sst2", TypedResource.class,
                () -> new TypedResource("sst2", ReadCache.Kind.SST, MIB, closed)).close();
        assertTrue("older SST must evict before ACTIVE: " + closed, closed.contains("sst"));
        assertFalse("ACTIVE must still survive: " + closed, closed.contains("active"));
    }

    @Test public void sealedShareCapsIdleSealedWithoutEvictingSstOrBlocks() throws Exception {
        var cache = new ReadCache(8 * MIB); // share = 7 MiB, sealedShare = 2 MiB
        var closed = ConcurrentHashMap.<String>newKeySet();
        long sstEvictBefore = ProcessMetrics.sstEvictions.sum();
        long blkEvictBefore = ProcessMetrics.blockEvictions.sum();

        cache.pin("sst1", TypedResource.class,
                () -> new TypedResource("sst1", ReadCache.Kind.SST, 2 * MIB, closed)).close();
        for (int i = 0; i < 3; i++) {
            int idx = i;
            cache.putBlock("blk" + idx, () -> MIB);
        }
        // Pin 4 MiB of sealed segments concurrently, then release s1 first (oldest) -> immediate urgent trim evicts s1!
        var s1 = cache.pin("s1", TypedResource.class,
                () -> new TypedResource("s1", ReadCache.Kind.SEALED_SEGMENT, 2 * MIB, closed));
        var s2 = cache.pin("s2", TypedResource.class,
                () -> new TypedResource("s2", ReadCache.Kind.SEALED_SEGMENT, 2 * MIB, closed));
        assertTrue(closed.isEmpty());
        s1.close();
        s2.close();
        assertTrue("oldest excess sealed segment must be evicted immediately on unpin: " + closed,
                closed.contains("s1"));
        assertFalse("newest sealed segment within 2 MiB cap stays resident", closed.contains("s2"));
        assertFalse("SST must NOT be evicted by sealed burst", closed.contains("sst1"));
        assertTrue("live sealed bytes must be capped at <= 2 MiB, was " + cache.liveSealedBytes(),
                cache.liveSealedBytes() <= 2 * MIB);
        assertEquals("zero SST evictions", sstEvictBefore, ProcessMetrics.sstEvictions.sum());
        assertEquals("zero block evictions", blkEvictBefore, ProcessMetrics.blockEvictions.sum());
        assertFalse("eviction cooldown must NOT trip", cache.hasRecentBlockEviction(System.nanoTime()));
    }

    @Test public void syncsWeightAndKindTransitionImmediatelyOnUnpin() throws Exception {
        var cache = new ReadCache(8 * MIB); // sealedShare = 2 MiB
        var closed = ConcurrentHashMap.<String>newKeySet();
        // Starts as tiny ACTIVE_SEGMENT (1 KiB), grows to 3 MiB and transitions to SEALED_SEGMENT while pinned.
        try (var pin = cache.pin("seg", TypedResource.class,
                () -> new TypedResource("seg", ReadCache.Kind.ACTIVE_SEGMENT, 1024, closed))) {
            assertEquals(1024L, cache.liveResourceBytes());
            assertEquals(0L, cache.liveSealedBytes());
            pin.get().weight = 3 * MIB;
            pin.get().kind = ReadCache.Kind.SEALED_SEGMENT;
        }
        // Without sleeping 50 ms, becameIdle urgent trim must observe the 3 MiB SEALED_SEGMENT and evict it!
        assertTrue("over-cap transitioned sealed segment must evict immediately without 50ms wait",
                closed.contains("seg"));
        assertEquals(0L, cache.liveSealedBytes());
        assertEquals(0L, cache.liveResourceBytes());
    }

    @Test public void purgeRetiredDefersCloseUntilLastPinReleases() throws Exception {
        var cache = new ReadCache(8 * MIB);
        var closed = ConcurrentHashMap.<String>newKeySet();
        long segPurgedBefore = ProcessMetrics.retiredSegmentsPurged.sum();
        long sealedEvictBefore = ProcessMetrics.sealedEvictions.sum();

        var pin = cache.pin("segA", TypedResource.class,
                () -> new TypedResource("segA", ReadCache.Kind.SEALED_SEGMENT, MIB, closed));
        cache.purgeRuns(java.util.List.of("segA"));
        assertFalse("pinned retired segment must not close while pinned", closed.contains("segA"));
        assertEquals(segPurgedBefore, ProcessMetrics.retiredSegmentsPurged.sum());

        pin.close();
        assertTrue("retired segment must close immediately when final pin drops", closed.contains("segA"));
        assertEquals(segPurgedBefore + 1, ProcessMetrics.retiredSegmentsPurged.sum());
        assertEquals("purge must never increment sealedEvictions", sealedEvictBefore, ProcessMetrics.sealedEvictions.sum());
        assertEquals(0L, ((Number) cache.snapshot().get("sealed_segment_bytes")).longValue());
        assertEquals(0L, cache.liveSealedBytes());
        assertNull(cache.pinIfPresent("segA", TypedResource.class));
    }

    @Test public void pinFailureReleasesErrorAndClosesDeferredRetiredSlot() throws Exception {
        var cache = new ReadCache(8 * MIB);
        var closed = ConcurrentHashMap.<String>newKeySet();
        // Opener throwing an Error must not strand slot.pins or leave slot wedged in ReadCache.
        assertThrows(AssertionError.class, () -> cache.pin("errKey", TypedResource.class, () -> {
            throw new AssertionError("boom");
        }));
        try (var recovered = cache.pin("errKey", TypedResource.class,
                () -> new TypedResource("errKey", ReadCache.Kind.SST, MIB, closed))) {
            assertNotNull(recovered.get());
        }

        // Waiter failing ClassCastException on a retired slot whose opener already unpinned must still close it!
        var opened = new java.util.concurrent.CountDownLatch(1);
        var proceed = new java.util.concurrent.CountDownLatch(1);
        var t1 = new Thread(() -> {
            try (var p1 = cache.pin("retCast", TypedResource.class, () -> {
                opened.countDown();
                try { proceed.await(); } catch (InterruptedException ignored) {}
                return new TypedResource("retCast", ReadCache.Kind.SEALED_SEGMENT, MIB, closed);
            })) {
                // p1 closes right after opening completes.
            } catch (Exception ignored) {}
        });
        t1.start();
        opened.await();
        var waiterFailed = new java.util.concurrent.atomic.AtomicBoolean();
        var t2 = new Thread(() -> {
            try {
                // Wrong class type causes ClassCastException after Futures.join(loading) succeeds!
                cache.pin("retCast", Resource.class, () -> { throw new AssertionError("unreachable"); });
            } catch (ClassCastException expected) {
                waiterFailed.set(true);
            } catch (Exception ignored) {}
        });
        t2.start();
        Thread.sleep(30);
        cache.purgeRuns(java.util.List.of("retCast"));
        proceed.countDown();
        t1.join(5_000);
        t2.join(5_000);
        assertTrue("wrong-type waiter must throw ClassCastException", waiterFailed.get());
        assertTrue("retired resource must be closed once failing waiter drops last pin", closed.contains("retCast"));
        assertNull(cache.pinIfPresent("retCast", TypedResource.class));
    }
}
