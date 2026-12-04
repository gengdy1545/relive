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
}
