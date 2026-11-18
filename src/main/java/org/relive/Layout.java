package org.relive;

import java.util.List;

/** A physical journal checkpoint and sorted-file inventory, independent of caller timestamps. */
record Layout(long generation, long position, long logicalBytes,
              long flushBytes, long compactionReadBytes, long compactionWriteBytes, List<Run> runs) {
    Layout {
        if (generation < 0 || position < 8 || logicalBytes < 0 || flushBytes < 0
                || compactionReadBytes < 0 || compactionWriteBytes < 0 || runs == null)
            throw new IllegalArgumentException("Invalid layout fields");
        runs = List.copyOf(runs);
        if (runs.stream().map(Run::name).distinct().count() != runs.size())
            throw new IllegalArgumentException("Invalid sorted file inventory");
        var levelOne = runs.stream().filter(run -> run.level() == 1).sorted(Run::compareFirst).toList();
        for (int i = 1; i < levelOne.size(); i++)
            if (!levelOne.get(i - 1).before(levelOne.get(i))) throw new IllegalArgumentException("Overlapping level-1 files");
    }
    record Bounds(String lower, String upper) {
        Bounds {
            Protocol.hex(lower, false, 131072);
            Protocol.hex(upper, false, 131072);
            if (lower.compareTo(upper) > 0) throw new IllegalArgumentException("Invalid file key bounds");
        }
        boolean overlaps(String from, boolean fromInclusive, String to, boolean toInclusive) {
            int above = from == null ? 1 : upper.compareTo(from);
            int below = to == null ? -1 : lower.compareTo(to);
            return (above > 0 || above == 0 && fromInclusive) && (below < 0 || below == 0 && toInclusive);
        }
    }
    /** Level-1 files have disjoint logical-key ranges, including every version and tombstone. */
    record Run(String name, int level, long bytes, Bounds bounds) {
        Run {
            if (name == null || !name.matches("[0-9a-f-]{36}\\.sst") || bounds == null
                    || level < 0 || level > 1 || bytes < 1)
                throw new IllegalArgumentException("Invalid file descriptor");
        }
        boolean overlaps(Protocol.Scan scan) {
            return bounds.overlaps(scan.lower(), scan.lowerInclusive(), scan.upper(), scan.upperInclusive());
        }
        int compareFirst(Run other) { return bounds.lower().compareTo(other.bounds.lower()); }
        boolean before(Run other) { return bounds.upper().compareTo(other.bounds.lower()) < 0; }
        boolean disjoint(Run other) { return before(other) || other.before(this); }
    }
    static Layout empty() { return new Layout(0, 8, 0, 0, 0, 0, List.of()); }
}
