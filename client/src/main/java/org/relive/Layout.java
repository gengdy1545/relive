package org.relive;

import com.google.gson.JsonParser;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

/** Immutable files of a shard at one layout generation. */
final class Layout {
    /**
     * READY: prepared and registered, not yet activated in this layout. ACTIVE: its writer may append. Readers of
     * cached layouts treat both as growing because activation can follow the observation. SEALED ends at its final
     * length and never changes. A flush removes a sealed segment
     * from the layout (RETIRED); its file stays for readers of older layouts.
     */
    enum State { READY, ACTIVE, SEALED }

    /**
     * Final length and statistics are set once sealed and are -1, 0 or null before. {@code rows} counts the row copies
     * stored in the records within the final length; {@code lower} and {@code upper} are the smallest and largest of
     * their keys, inclusive hex, or null for a key longer than {@link #MAX_BOUND_CHARS}.
     */
    record Segment(UUID id, String owner, State state, long readyAt, long activatedAt, long sealedAt,
                   long length, long rows, long minTs, long maxTs,
                   String lower, String upper) {
        public Segment {
            if (id == null || owner == null || state == null || (state == State.SEALED) != (length >= 0)
                    || (state != State.SEALED || rows == 0) && (lower != null || upper != null))
                throw new IllegalArgumentException("Invalid segment");
            bounds(lower, upper);
        }
        boolean ready() { return state == State.READY; }
        boolean active() { return state == State.ACTIVE; }
        boolean sealed() { return state == State.SEALED; }
        /** A sealed segment without records, such as an unused spare, has nothing to read or flush. */
        boolean empty() { return sealed() && rows == 0; }

        Segment activate(long at) { return new Segment(id, owner, State.ACTIVE, readyAt, at, 0, -1, 0, 0, 0, null, null); }

        Segment seal(LayoutEvent.Sealed seal, long at) {
            return new Segment(id, owner, State.SEALED, readyAt, activatedAt, at, seal.length(), seal.rows(), seal.minTs(),
                    seal.maxTs(), seal.lower(), seal.upper());
        }

        boolean sealedAs(LayoutEvent.Sealed seal) {
            return sealed() && length == seal.length() && rows == seal.rows() && minTs == seal.minTs() && maxTs == seal.maxTs()
                    && java.util.Objects.equals(lower, seal.lower()) && java.util.Objects.equals(upper, seal.upper());
        }
    }

    /** The longest key bound, in hex characters, that a segment descriptor carries: keys of up to 1 KiB. */
    static final int MAX_BOUND_CHARS = 2048;

    /** A key as a segment's bound, or null when it is too long to carry in metadata; never a shortened key. */
    static String bound(String key) { return key == null || key.length() > MAX_BOUND_CHARS ? null : key; }

    /** Optional inclusive hex bounds: each is a valid nonempty key when present, and they are ordered. */
    static void bounds(String lower, String upper) {
        if (lower != null) Protocol.hex(lower, false, MAX_BOUND_CHARS);
        if (upper != null) Protocol.hex(upper, false, MAX_BOUND_CHARS);
        if (lower != null && upper != null && lower.compareTo(upper) > 0) throw new IllegalArgumentException("Invalid key bounds");
    }

    /** Level 0 lives on the shared filesystem, level 1 in object storage. Keys are inclusive hex bounds. */
    record Run(UUID id, int level, long bytes, long rows, String lower, String upper, long minTs, long maxTs,
               int tailBytes) {
        Run(UUID id, int level, long bytes, long rows, String lower, String upper, long minTs, long maxTs) {
            this(id, level, bytes, rows, lower, upper, minTs, maxTs, 0);
        }

        Run withoutTail() {
            return tailBytes == 0 ? this : new Run(id, level, bytes, rows, lower, upper, minTs, maxTs);
        }

        public Run {
            if (tailBytes != 0 && (level != 1 || !SortedRun.usableTail(tailBytes, bytes)))
                throw new IllegalArgumentException("Invalid L1 directory hint");
            if (id == null || level < 0 || level > 1 || bytes < 1 || rows < 1 || minTs < 0 || maxTs < minTs)
                throw new IllegalArgumentException("Invalid run");
            new SortedRun.Bounds(lower, upper);
        }
        boolean overlaps(Run other) {
            return lower.compareTo(other.upper) <= 0 && upper.compareTo(other.lower) >= 0;
        }
    }

    /** Keep legacy events and worker digests byte-identical when the optional hint is absent. */
    static final class RunSerializer implements com.google.gson.JsonSerializer<Run> {
        private record Legacy(UUID id, int level, long bytes, long rows, String lower, String upper, long minTs, long maxTs) {}
        @Override public com.google.gson.JsonElement serialize(Run r, java.lang.reflect.Type type,
                                                               com.google.gson.JsonSerializationContext context) {
            var obj = context.serialize(new Legacy(r.id(), r.level(), r.bytes(), r.rows(), r.lower(), r.upper(),
                    r.minTs(), r.maxTs())).getAsJsonObject();
            if (r.tailBytes() != 0) obj.addProperty("tailBytes", r.tailBytes());
            return obj;
        }
    }

    static final Layout EMPTY = new Layout(0, Map.of(), List.of(), List.of());

    private final long generation;
    private final Map<UUID, Segment> segments;
    private final List<Run> level0, level1;
    /** Derived on first use; it belongs to this layout only. */
    private volatile FileIndex files;

    private Layout(long generation, Map<UUID, Segment> segments, List<Run> level0, List<Run> level1) {
        this.generation = generation;
        this.segments = java.util.Collections.unmodifiableMap(segments);
        this.level0 = List.copyOf(level0);
        this.level1 = List.copyOf(level1);
    }

    long generation() { return generation; }
    java.util.Collection<Segment> segments() { return segments.values(); }
    Segment segment(UUID id) { return segments.get(id); }
    List<Run> level0() { return level0; }
    List<Run> level1() { return level1; }

    /** This layout's files by key range and timestamp, built once and shared by the queries that read this layout. */
    FileIndex files() {
        var index = files;
        if (index == null) files = index = new FileIndex(this);
        return index;
    }

    /** Applies one event; an event that contradicts this layout means corrupted metadata. */
    Layout apply(LayoutEvent event) {
        var segments = new LinkedHashMap<>(this.segments);
        var level0 = new ArrayList<>(this.level0);
        var level1 = new ArrayList<>(this.level1);
        if (event instanceof LayoutEvent.Ready ready) {
            var segment = new Segment(ready.segment(), ready.owner(), State.READY, ready.at(), 0, 0, -1, 0, 0, 0, null, null);
            if (segments.put(ready.segment(), segment) != null) throw invalid("segment registered twice", ready.segment());
        } else if (event instanceof LayoutEvent.Rotate rotate) {
            seal(segments, rotate.owner(), rotate.sealed(), rotate.at());
            var next = segments.get(rotate.activated());
            if (next == null || !next.ready() || !next.owner().equals(rotate.owner()))
                throw invalid("activating a segment that is not its writer's READY segment", rotate.activated());
            for (var other : segments.values())
                if (other.active() && other.owner().equals(rotate.owner()))
                    throw invalid("a writer with two active segments", rotate.activated());
            segments.put(next.id(), next.activate(rotate.at()));
        } else if (event instanceof LayoutEvent.Seal seal) {
            if (seal.sealed().isEmpty()) throw new IllegalArgumentException("Invalid layout event: empty seal");
            seal(segments, seal.owner(), seal.sealed(), seal.at());
        } else if (event instanceof LayoutEvent.Flush flush) {
            for (var id : flush.segments()) {
                var current = segments.remove(id);
                if (current == null || !current.sealed()) throw invalid("flushing a segment that is not sealed", id);
            }
            for (var run : flush.outputs()) {
                if (run.level() != 0) throw invalid("flush output is not level 0", run.id());
                add(level0, run);
            }
        } else if (event instanceof LayoutEvent.Lower lower) {
            remove(level0, lower.level0());
            remove(level1, lower.level1());
            for (var run : lower.outputs()) {
                if (run.level() != 1) throw invalid("lowering output is not level 1", run.id());
                for (var other : level1) if (other.overlaps(run)) throw invalid("overlapping level-1 runs", run.id());
                add(level1, run);
            }
        } else throw new IllegalArgumentException("Unknown layout event");
        return new Layout(generation + 1, segments, level0, level1);
    }

    /**
     * Seals a writer's ACTIVE segments, or READY ones without records. Sealing a sealed segment again with the same
     * final state changes nothing; any other final state contradicts the first.
     */
    private static void seal(Map<UUID, Segment> segments, String owner, List<LayoutEvent.Sealed> sealed, long at) {
        for (var seal : sealed) {
            var current = segments.get(seal.segment());
            if (current == null || !current.owner().equals(owner)) throw invalid("sealing another writer's or an unknown segment", seal.segment());
            if (current.sealed()) {
                if (!current.sealedAs(seal)) throw invalid("segment sealed twice with different final states", seal.segment());
            } else if (current.active() || seal.rows() == 0) {
                segments.put(seal.segment(), current.seal(seal, at));
            } else {
                throw invalid("sealing records into a segment that was never active", seal.segment());
            }
        }
    }

    private static void add(List<Run> runs, Run run) {
        if (runs.stream().anyMatch(other -> other.id().equals(run.id()))) throw invalid("run published twice", run.id());
        runs.add(run);
    }

    private static void remove(List<Run> runs, List<UUID> ids) {
        for (var id : ids) if (!runs.removeIf(run -> run.id().equals(id))) throw invalid("replacing an unknown run", id);
    }

    private static IllegalArgumentException invalid(String what, UUID id) {
        return new IllegalArgumentException("Invalid layout event: " + what + " " + id);
    }

    /** JSON lines, so a checkpoint splits into pages at record boundaries. */
    List<String> lines() {
        var lines = new ArrayList<String>();
        lines.add(Protocol.JSON.toJson(Map.of("generation", generation)));
        segments.values().forEach(segment -> lines.add("{\"segment\":" + Protocol.JSON.toJson(segment) + "}"));
        level0.forEach(run -> lines.add("{\"run\":" + Protocol.JSON.toJson(run) + "}"));
        level1.forEach(run -> lines.add("{\"run\":" + Protocol.JSON.toJson(run) + "}"));
        return lines;
    }

    static Layout fromLines(List<String> lines) {
        if (lines.isEmpty()) throw new IllegalArgumentException("Empty layout checkpoint");
        var header = JsonParser.parseString(lines.get(0)).getAsJsonObject();
        if (!header.keySet().equals(Set.of("generation"))) throw new IllegalArgumentException("Invalid layout checkpoint header");
        var segments = new LinkedHashMap<UUID, Segment>();
        var level0 = new ArrayList<Run>();
        var level1 = new ArrayList<Run>();
        for (String line : lines.subList(1, lines.size())) {
            var object = JsonParser.parseString(line).getAsJsonObject();
            if (object.size() != 1) throw new IllegalArgumentException("Invalid layout checkpoint line");
            if (object.has("segment")) {
                var segment = Protocol.decode(Protocol.JSON.toJson(object.get("segment")), Segment.class);
                if (segments.put(segment.id(), segment) != null) throw new IllegalArgumentException("Duplicate checkpoint segment");
            } else if (object.has("run")) {
                var run = Protocol.decode(Protocol.JSON.toJson(object.get("run")), Run.class);
                (run.level() == 0 ? level0 : level1).add(run);
            } else throw new IllegalArgumentException("Unknown layout checkpoint entry");
        }
        var ordered = new ArrayList<>(level1);
        ordered.sort(java.util.Comparator.comparing(Run::lower));
        for (int i = 1; i < ordered.size(); i++)
            if (ordered.get(i - 1).overlaps(ordered.get(i))) throw new IllegalArgumentException("Overlapping level-1 checkpoint runs");
        return new Layout(header.get("generation").getAsLong(), segments, level0, level1);
    }

    @Override public boolean equals(Object other) {
        return other instanceof Layout layout && generation == layout.generation
                && segments.equals(layout.segments) && new HashSet<>(level0).equals(new HashSet<>(layout.level0))
                && new HashSet<>(level1).equals(new HashSet<>(layout.level1));
    }

    @Override public int hashCode() { return Long.hashCode(generation); }
    @Override public String toString() {
        return "Layout{generation=" + generation + ", segments=" + segments.size() + ", l0=" + level0.size() + ", l1=" + level1.size() + "}";
    }
}
