package org.relive;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;

/**
 * The files of one layout that a scan at a read timestamp may need, found without visiting every descriptor. It is
 * derived from one immutable layout and lives with it, so a query never mixes the files or statistics of different
 * generations; it adds no rule for when a layout is current.
 *
 * <p>Descriptors only exclude files that cannot hold a visible row: a key range disjoint from the scan, or a smallest
 * timestamp above the read timestamp. A missing bound excludes nothing on its side. READY and ACTIVE segments are
 * growing candidates: a cached layout may still show READY after its writer activated it and acknowledged writes.
 * Their statistics cannot exclude them; only SEALED segments without records are omitted.
 */
final class FileIndex {
    private final List<Layout.Segment> growing;
    private final Intervals<Layout.Segment> sealed;
    private final List<Layout.Segment> sealedNewestFirst;
    private final long totalEstSealedBytes;
    private final Intervals<Layout.Run> level0;
    /** Nonoverlapping, so ordered by both bounds. */
    private final Layout.Run[] level1;

    private record EligibleCache(long budget, Set<UUID> ids) {}
    private volatile EligibleCache eligibleCache;

    FileIndex(Layout layout) {
        var growing = new ArrayList<Layout.Segment>();
        var sealed = new ArrayList<Layout.Segment>();
        long estSealed = 0L;
        for (var segment : layout.segments()) {
            if (segment.ready() || segment.active()) growing.add(segment);
            else if (segment.sealed() && !segment.empty()) {
                sealed.add(segment);
                estSealed += estimatedSealedBytes(segment);
            }
        }
        this.growing = List.copyOf(growing);
        this.sealed = new Intervals<>(sealed, Layout.Segment::lower, Layout.Segment::upper);
        var newest = new ArrayList<>(sealed);
        newest.sort(Comparator.comparingLong(Layout.Segment::maxTs).reversed()
                .thenComparing(Comparator.comparingLong(Layout.Segment::sealedAt).reversed())
                .thenComparing(Layout.Segment::id));
        this.sealedNewestFirst = List.copyOf(newest);
        this.totalEstSealedBytes = estSealed;
        this.level0 = new Intervals<>(layout.level0(), Layout.Run::lower, Layout.Run::upper);
        this.level1 = layout.level1().toArray(Layout.Run[]::new);
        java.util.Arrays.sort(this.level1, Comparator.comparing(Layout.Run::lower));
    }

    /** Estimated decoded {@link SegmentPointIndex} footprint for cache budgeting. */
    static long estimatedSealedBytes(Layout.Segment segment) {
        return Math.max(4096L, segment.length() + 44L * segment.rows());
    }

    /**
     * Whether {@code segment} belongs to the newest-sealed prefix that fits inside {@code sealedBudget}.
     * Zero allocation on the common path when all sealed segments fit in {@code sealedBudget}.
     */
    boolean isSealedCacheEligible(Layout.Segment segment, long sealedBudget) {
        if (sealedBudget <= 0) return false;
        if (totalEstSealedBytes <= sealedBudget) return true;
        var cached = eligibleCache;
        if (cached != null && cached.budget() == sealedBudget) return cached.ids().contains(segment.id());
        var ids = new HashSet<UUID>();
        long used = 0L;
        for (var s : sealedNewestFirst) {
            long est = estimatedSealedBytes(s);
            if (used + est > sealedBudget) continue;
            used += est;
            ids.add(s.id());
        }
        var built = new EligibleCache(sealedBudget, Set.copyOf(ids));
        eligibleCache = built;
        return built.ids().contains(segment.id());
    }

    List<Layout.Segment> growing() { return growing; }
    int sealedFiles() { return sealed.size(); }
    int level0Files() { return level0.size(); }
    int level1Files() { return level1.length; }

    /** SEALED segments that may hold a row of the scan at or below {@code ts}, by lower bound. */
    List<Layout.Segment> sealed(Protocol.Scan scan, long ts) {
        var found = new ArrayList<Layout.Segment>();
        sealed.find(scan, segment -> { if (segment.minTs() <= ts) found.add(segment); });
        return found;
    }

    /** Level-0 SSTs that may hold a row of the scan at or below {@code ts}, by lower bound. */
    List<Layout.Run> level0(Protocol.Scan scan, long ts) {
        var found = new ArrayList<Layout.Run>();
        level0.find(scan, run -> { if (run.minTs() <= ts) found.add(run); });
        return found;
    }

    /** Level-1 SSTs that may hold a row of the scan at or below {@code ts}, in key order. */
    List<Layout.Run> level1(Protocol.Scan scan, long ts) {
        // The first run that does not end before the scan; later ones start after it once one starts past the scan.
        int low = 0, high = level1.length;
        while (low < high) {
            int mid = (low + high) >>> 1;
            if (reaches(level1[mid].upper(), scan)) high = mid;
            else low = mid + 1;
        }
        var found = new ArrayList<Layout.Run>();
        for (int i = low; i < level1.length && starts(level1[i].lower(), scan); i++)
            if (level1[i].minTs() <= ts) found.add(level1[i]);
        return found;
    }

    /** Whether a file ending at {@code upper} (null: unbounded) reaches the scan's lower end. */
    static boolean reaches(String upper, Protocol.Scan scan) {
        if (upper == null || scan.lower() == null) return true;
        int c = upper.compareTo(scan.lower());
        return c > 0 || c == 0 && scan.lowerInclusive();
    }

    /** Whether a file starting at {@code lower} (null: unbounded) starts by the scan's upper end. */
    static boolean starts(String lower, Protocol.Scan scan) {
        if (lower == null || scan.upper() == null) return true;
        int c = lower.compareTo(scan.upper());
        return c < 0 || c == 0 && scan.upperInclusive();
    }

    /**
     * Possibly overlapping key intervals sorted by lower bound, unbounded ones first. Each node of the implicit
     * search tree over that order knows the highest upper bound beneath it, so a lookup skips every subtree that ends
     * before the scan and stops where lower bounds pass its end.
     */
    private static final class Intervals<T> {
        private final List<T> items;
        private final String[] lowers, uppers, highest;

        Intervals(Collection<T> files, Function<T, String> lower, Function<T, String> upper) {
            var sorted = new ArrayList<>(files);
            sorted.sort(Comparator.comparing(lower, Comparator.nullsFirst(Comparator.naturalOrder())));
            items = List.copyOf(sorted);
            int n = items.size();
            lowers = new String[n];
            uppers = new String[n];
            highest = new String[n];
            for (int i = 0; i < n; i++) {
                lowers[i] = lower.apply(items.get(i));
                uppers[i] = upper.apply(items.get(i));
            }
            if (n > 0) build(0, n);
        }

        int size() { return items.size(); }

        /** Sets the highest upper bound of the subtree over [from, to) at its root; null is unbounded. */
        private String build(int from, int to) {
            int mid = (from + to) >>> 1;
            String high = uppers[mid];
            if (from < mid) high = higher(high, build(from, mid));
            if (mid + 1 < to) high = higher(high, build(mid + 1, to));
            return highest[mid] = high;
        }

        private static String higher(String a, String b) {
            return a == null || b == null ? null : a.compareTo(b) >= 0 ? a : b;
        }

        void find(Protocol.Scan scan, java.util.function.Consumer<T> into) { find(0, items.size(), scan, into); }

        private void find(int from, int to, Protocol.Scan scan, java.util.function.Consumer<T> into) {
            if (from >= to) return;
            int mid = (from + to) >>> 1;
            if (!reaches(highest[mid], scan)) return;
            find(from, mid, scan, into);
            if (!starts(lowers[mid], scan)) return;
            if (reaches(uppers[mid], scan)) into.accept(items.get(mid));
            find(mid + 1, to, scan, into);
        }
    }
}
