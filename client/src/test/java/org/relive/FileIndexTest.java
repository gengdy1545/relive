package org.relive;

import org.junit.Test;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.UUID;

import static org.junit.Assert.*;

public class FileIndexTest {
    /** Keys around the edges of unsigned byte order: SIBench's empty key 00, prefixes, extensions and ff. */
    private static final List<String> KEYS = List.of("00", "0000", "000000", "0001", "00ff", "01", "0100", "10", "1000",
            "10ff", "11", "7f", "80", "8000", "fe", "feff", "ff", "ff00", "ffff", "ffffff");

    private record File(String lower, String upper, long minTs, long maxTs) {}

    private static Layout.Segment sealed(String lower, String upper, long minTs, long maxTs) {
        return new Layout.Segment(UUID.randomUUID(), "w", Layout.State.SEALED, 1, 2, 3, 64, 5, minTs, maxTs, lower, upper);
    }

    private static Layout.Run run(int level, String lower, String upper, long minTs, long maxTs) {
        return new Layout.Run(UUID.randomUUID(), level, 100, 5, lower, upper, minTs, maxTs);
    }

    /** A layout holding exactly these files, built through its own events. */
    private static Layout layout(List<Layout.Segment> sealed, List<Layout.Run> level0, List<Layout.Run> level1, int active) {
        var layout = Layout.EMPTY;
        for (var segment : sealed) {
            layout = layout.apply(new LayoutEvent.Ready(UUID.randomUUID(), segment.id(), "w" + segment.id(), 1))
                    .apply(new LayoutEvent.Rotate(UUID.randomUUID(), "w" + segment.id(), List.of(), segment.id(), 2))
                    .apply(new LayoutEvent.Seal(UUID.randomUUID(), "w" + segment.id(), List.of(new LayoutEvent.Sealed(segment.id(),
                            64, 5, segment.minTs(), segment.maxTs(), segment.lower(), segment.upper())), 3));
        }
        for (int i = 0; i < active; i++) {
            var id = UUID.randomUUID();
            layout = layout.apply(new LayoutEvent.Ready(UUID.randomUUID(), id, "a" + i, 1))
                    .apply(new LayoutEvent.Rotate(UUID.randomUUID(), "a" + i, List.of(), id, 2));
        }
        if (!level0.isEmpty()) layout = layout.apply(new LayoutEvent.Flush(UUID.randomUUID(), UUID.randomUUID(), List.of(), level0, 4));
        if (!level1.isEmpty()) layout = layout.apply(new LayoutEvent.Lower(UUID.randomUUID(), UUID.randomUUID(), List.of(), List.of(), level1, 5));
        return layout;
    }

    /** Whether a key lies within a file's inclusive bounds, a missing bound admitting every key on its side. */
    private static boolean holds(String lower, String upper, String key) {
        return (lower == null || lower.compareTo(key) <= 0) && (upper == null || key.compareTo(upper) <= 0);
    }

    private static boolean admits(Protocol.Scan scan, String key) {
        int low = scan.lower() == null ? 1 : key.compareTo(scan.lower());
        int high = scan.upper() == null ? -1 : key.compareTo(scan.upper());
        return (low > 0 || low == 0 && scan.lowerInclusive()) && (high < 0 || high == 0 && scan.upperInclusive());
    }

    private static String key(Random random) { return KEYS.get(random.nextInt(KEYS.size())); }

    private static Set<UUID> segments(java.util.Collection<Layout.Segment> segments) {
        var ids = new HashSet<UUID>();
        segments.forEach(segment -> ids.add(segment.id()));
        return ids;
    }

    private static Set<UUID> runs(java.util.Collection<Layout.Run> runs) {
        var ids = new HashSet<UUID>();
        runs.forEach(run -> ids.add(run.id()));
        return ids;
    }

    private static String[] ordered(Random random, boolean open) {
        String a = open && random.nextInt(5) == 0 ? null : key(random), b = open && random.nextInt(5) == 0 ? null : key(random);
        if (a != null && b != null && a.compareTo(b) > 0) return new String[]{b, a};
        return new String[]{a, b};
    }

    private static Protocol.Scan scan(Random random) {
        if (random.nextInt(4) == 0) {
            String key = key(random);
            return new Protocol.Scan(key, true, key, true, false, 1);
        }
        var bounds = ordered(random, true);
        return new Protocol.Scan(bounds[0], random.nextBoolean(), bounds[1], random.nextBoolean(), random.nextBoolean(), 0);
    }

    @Test public void lookupsReturnExactlyTheFilesALinearFilterKeeps() {
        var random = new Random(43);
        for (int trial = 0; trial < 300; trial++) {
            var sealed = new ArrayList<Layout.Segment>();
            var level0 = new ArrayList<Layout.Run>();
            for (int i = random.nextInt(12); i > 0; i--) {
                var bounds = ordered(random, true);
                long minTs = random.nextInt(20);
                sealed.add(sealed(bounds[0], bounds[1], minTs, minTs + random.nextInt(20)));
            }
            for (int i = random.nextInt(12); i > 0; i--) {
                var bounds = ordered(random, false);
                long minTs = random.nextInt(20);
                level0.add(run(0, bounds[0], bounds[1], minTs, minTs + random.nextInt(20)));
            }
            // Level 1 partitions a sorted sample of keys into disjoint ranges.
            var cuts = new ArrayList<>(new java.util.TreeSet<>(KEYS.subList(0, 1 + random.nextInt(KEYS.size()))));
            var level1 = new ArrayList<Layout.Run>();
            for (int i = 0; i < cuts.size(); ) {
                int end = Math.min(cuts.size(), i + 1 + random.nextInt(3));
                long minTs = random.nextInt(20);
                if (random.nextInt(4) != 0) level1.add(run(1, cuts.get(i), cuts.get(end - 1), minTs, minTs + random.nextInt(20)));
                i = end;
            }
            java.util.Collections.shuffle(level1, random);
            var layout = layout(sealed, level0, level1, random.nextInt(3));
            var index = layout.files();
            for (int probe = 0; probe < 40; probe++) {
                var scan = scan(random);
                long ts = random.nextInt(45);
                var segments = index.sealed(scan, ts);
                var runs0 = index.level0(scan, ts);
                var runs1 = index.level1(scan, ts);
                assertEquals(segments(expected(sealed, scan, ts, Layout.Segment::lower, Layout.Segment::upper, Layout.Segment::minTs)), segments(segments));
                assertEquals(runs(expected(level0, scan, ts, Layout.Run::lower, Layout.Run::upper, Layout.Run::minTs)), runs(runs0));
                assertEquals(runs(expected(level1, scan, ts, Layout.Run::lower, Layout.Run::upper, Layout.Run::minTs)), runs(runs1));
                for (int i = 1; i < runs1.size(); i++) assertTrue(runs1.get(i - 1).upper().compareTo(runs1.get(i).lower()) < 0);
                assertEquals(segments.size(), new HashSet<>(segments).size());
                assertEquals(layout.segments().stream().filter(Layout.Segment::active).count(), index.growing().size());
            }
        }
    }

    /**
     * The linear filter by descriptors, checked in turn against keys: a file holding a key the scan admits is kept,
     * whatever its timestamps besides a smallest one above the read timestamp.
     */
    private static <T> Set<T> expected(List<T> files, Protocol.Scan scan, long ts, java.util.function.Function<T, String> lower,
                                       java.util.function.Function<T, String> upper, java.util.function.ToLongFunction<T> minTs) {
        var kept = new HashSet<T>();
        for (var file : files) {
            boolean overlaps = FileIndex.reaches(upper.apply(file), scan) && FileIndex.starts(lower.apply(file), scan);
            if (overlaps && minTs.applyAsLong(file) <= ts) kept.add(file);
            for (var key : KEYS)
                if (holds(lower.apply(file), upper.apply(file), key) && admits(scan, key)) assertTrue(file + " " + scan, overlaps);
        }
        return kept;
    }

    @Test public void boundaryKeysPrefixesAndOpenEndsAreHonoured() {
        var empty = sealed("00", "00", 1, 1);       // SIBench's empty key alone
        var prefix = sealed("0000", "00ff", 1, 1);  // keys extending the empty key
        var high = sealed("ff", null, 1, 1);        // no upper bound
        var unknown = sealed(null, null, 1, 1);     // a descriptor without key bounds
        var index = layout(List.of(empty, prefix, high, unknown), List.of(), List.of(), 0).files();
        assertEquals(segments(List.of(empty, unknown)), segments(index.sealed(new Protocol.Scan("00", true, "00", true, false, 1), 5)));
        // 00 is below every key that extends it.
        assertEquals(segments(List.of(prefix, unknown)), segments(index.sealed(new Protocol.Scan("00", false, "01", false, false, 0), 5)));
        assertEquals(segments(List.of(empty, prefix, unknown)), segments(index.sealed(new Protocol.Scan(null, false, "0000", true, false, 0), 5)));
        assertEquals(segments(List.of(empty, unknown)), segments(index.sealed(new Protocol.Scan(null, false, "0000", false, false, 0), 5)));
        assertEquals(segments(List.of(prefix, unknown)), segments(index.sealed(new Protocol.Scan("00ff", true, "fe", true, false, 0), 5)));
        assertEquals(segments(List.of(unknown)), segments(index.sealed(new Protocol.Scan("00ff", false, "ff", false, false, 0), 5)));
        assertEquals(segments(List.of(high, unknown)), segments(index.sealed(new Protocol.Scan("ffffff", true, "ffffff", true, false, 1), 5)));
        assertEquals(4, index.sealed(new Protocol.Scan(null, false, null, false, true, 0), 5).size());
    }

    @Test public void onlyASmallestTimestampAboveTheReadExcludes() {
        var newer = run(0, "01", "05", 10, 20);
        var older = run(0, "01", "05", 1, 3);
        var index = layout(List.of(), List.of(newer, older), List.of(), 0).files();
        var scan = new Protocol.Scan("03", true, "03", true, false, 1);
        // A file entirely older than the read may hold the visible version; one entirely newer cannot.
        assertEquals(List.of(older), index.level0(scan, 9));
        assertEquals(Set.of(newer, older), Set.copyOf(index.level0(scan, 10)));
        assertEquals(Set.of(newer, older), Set.copyOf(index.level0(scan, 30)));
        assertEquals(List.of(), index.level0(scan, 0));
    }

    @Test public void growingSegmentsAreCandidatesEvenWhenTheirDescriptorsAreEmpty() {
        var layout = layout(List.of(sealed("10", "20", 1, 1)), List.of(), List.of(), 2);
        var index = layout.files();
        assertEquals(2, index.growing().size());
        assertEquals(List.of(), index.sealed(new Protocol.Scan("90", true, "90", true, false, 1), 5));
        var id = UUID.randomUUID();
        var withSpare = layout.apply(new LayoutEvent.Ready(UUID.randomUUID(), id, "s", 1));
        assertEquals(3, withSpare.files().growing().size());
        assertEquals(0, withSpare.segment(id).rows());
        assertEquals(-1, withSpare.segment(id).length());
        assertFalse("only a sealed segment can be proven empty", withSpare.segment(id).empty());
        assertTrue(segments(withSpare.files().growing()).contains(id));
        // Only an authoritative SEALED descriptor proves that an empty segment cannot grow.
        var withEmpty = withSpare.apply(new LayoutEvent.Seal(UUID.randomUUID(), "s", List.of(LayoutEvent.Sealed.empty(id)), 2)).files();
        assertEquals(1, withEmpty.sealedFiles());
        assertEquals(2, withEmpty.growing().size());
        assertFalse(segments(withEmpty.growing()).contains(id));
    }

    @Test public void eachLayoutKeepsItsOwnIndex() {
        var first = run(0, "01", "05", 1, 1);
        var layout = layout(List.of(), List.of(first), List.of(), 0);
        var index = layout.files();
        assertSame(index, layout.files());
        var next = layout.apply(new LayoutEvent.Lower(UUID.randomUUID(), UUID.randomUUID(), List.of(first.id()), List.of(),
                List.of(run(1, "01", "05", 1, 1)), 6));
        var scan = new Protocol.Scan("02", true, "02", true, false, 1);
        // A query that read the older layout keeps its files and statistics after the replacement is published.
        assertEquals(List.of(first), index.level0(scan, 5));
        assertEquals(List.of(), next.files().level0(scan, 5));
        assertEquals(1, next.files().level1(scan, 5).size());
        assertEquals(List.of(), index.level1(scan, 5));
    }
}
