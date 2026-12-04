package org.relive;

import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicLongArray;

/**
 * Cumulative durations in a fixed layout: count, failed, bytes, microseconds, then 32 power-of-two microsecond
 * buckets (upper bounds 1, 2, 4, ... µs; the last is unbounded). Snapshots of equal layout add element-wise.
 * A second, finer histogram ({@link #fine}) keeps 16 linear sub-buckets per power of two of nanoseconds, so its
 * percentiles are upper bounds within 1/16 of the value; it also keeps the maximum.
 */
final class Latency {
    static final int SLOTS = 36;
    /** Fine layout: count, nanoseconds, maximum nanoseconds, then {@link #FINE_BUCKETS} buckets. */
    static final int FINE_BUCKETS = 61 * 16, FINE_SLOTS = 3 + FINE_BUCKETS;
    private final AtomicLongArray counts = new AtomicLongArray(SLOTS);
    private final AtomicLongArray fine = new AtomicLongArray(FINE_SLOTS);
    private final AtomicLong maximum = new AtomicLong();

    void record(long nanos) { record(nanos, true); }

    void record(long nanos, boolean completed) {
        long micros = Math.max(0, nanos) / 1000;
        counts.incrementAndGet(0);
        if (!completed) counts.incrementAndGet(1);
        counts.addAndGet(3, micros);
        counts.incrementAndGet(4 + Math.min(31, micros == 0 ? 0 : 64 - Long.numberOfLeadingZeros(micros - 1)));
        long value = Math.max(0, nanos);
        fine.incrementAndGet(0);
        fine.addAndGet(1, value);
        fine.incrementAndGet(3 + bucket(value));
        long seen;
        while (value > (seen = maximum.get()) && !maximum.compareAndSet(seen, value)) { /* retry */ }
    }

    long[] snapshot() {
        long[] copy = new long[SLOTS];
        for (int i = 0; i < SLOTS; i++) copy[i] = counts.get(i);
        return copy;
    }

    long[] fine() {
        long[] copy = new long[FINE_SLOTS];
        for (int i = 0; i < FINE_SLOTS; i++) copy[i] = fine.get(i);
        copy[2] = maximum.get();
        return copy;
    }

    /** Values below 16 ns are exact; above, 16 sub-buckets per power of two. */
    static int bucket(long nanos) {
        if (nanos < 16) return (int) nanos;
        int exponent = 63 - Long.numberOfLeadingZeros(nanos);
        int sub = (int) (nanos >>> (exponent - 4)) & 15;
        return Math.min(FINE_BUCKETS - 1, (exponent - 3) * 16 + sub);
    }

    /** The largest value a bucket holds. */
    static long upperBound(int bucket) {
        if (bucket < 16) return bucket;
        int exponent = bucket / 16 + 3, sub = bucket % 16;
        return ((16L + sub + 1) << (exponent - 4)) - 1;
    }

    /** Adds fine snapshots element-wise; the maximum is the larger one. */
    static long[] add(long[] a, long[] b) {
        long[] sum = a.clone();
        for (int i = 0; i < sum.length; i++) sum[i] = i == 2 ? Math.max(a[i], b[i]) : a[i] + b[i];
        return sum;
    }

    /** Upper bound of a percentile of a fine snapshot, in nanoseconds, capped at the maximum. */
    static long percentile(long[] fine, double percent) {
        long count = fine[0];
        if (count == 0) return 0;
        long target = Math.max(1, (long) Math.ceil(count * percent / 100.0));
        long seen = 0;
        for (int i = 0; i < FINE_BUCKETS; i++) {
            seen += fine[3 + i];
            if (seen >= target) return Math.min(upperBound(i), fine[2]);
        }
        return fine[2];
    }

    /** Count, mean, p50, p90, p95, p99 and max in milliseconds. */
    static java.util.Map<String, Object> describe(long[] fine) {
        var out = new java.util.LinkedHashMap<String, Object>();
        out.put("count", fine[0]);
        out.put("mean_ms", fine[0] == 0 ? 0.0 : fine[1] / 1e6 / fine[0]);
        for (double p : new double[]{50, 90, 95, 99}) out.put("p" + (int) p + "_ms", percentile(fine, p) / 1e6);
        out.put("max_ms", fine[2] / 1e6);
        return out;
    }
}
