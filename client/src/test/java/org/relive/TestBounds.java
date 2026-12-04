package org.relive;

import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;

/**
 * Shared waits and process-wide counters for the client tests.
 */
final class TestBounds {
    private TestBounds() {}

    /** Background layout refreshes this process has performed, summed over its entries. */
    static long layoutRefreshes() {
        return LayoutCache.stats().stream().mapToLong(entry -> (Long) entry.get("refreshes")).sum();
    }

    /** Polls until {@code condition} holds, failing after ten seconds. */
    static void await(String what, Callable<Boolean> condition) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (!condition.call()) {
            if (System.nanoTime() > deadline) throw new AssertionError("Timed out waiting for " + what);
            Thread.sleep(10);
        }
    }
}
