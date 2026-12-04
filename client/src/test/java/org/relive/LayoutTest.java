package org.relive;

import org.junit.Test;

import java.io.IOException;
import java.util.List;
import java.util.UUID;

import static org.junit.Assert.*;

public class LayoutTest {
    private static Layout.Run run(int level, String lower, String upper) {
        return new Layout.Run(UUID.randomUUID(), level, 100, 10, lower, upper, 1, 9);
    }

    private static LayoutEvent.Ready ready(UUID segment, String owner) {
        return new LayoutEvent.Ready(UUID.randomUUID(), segment, owner, 1);
    }

    private static LayoutEvent.Sealed sealed(UUID segment, long length) {
        return new LayoutEvent.Sealed(segment, length, 5, 1, 9, "01", "09");
    }

    private static LayoutEvent.Rotate rotate(String owner, UUID activated, LayoutEvent.Sealed... sealed) {
        return new LayoutEvent.Rotate(UUID.randomUUID(), owner, List.of(sealed), activated, 2);
    }

    private static LayoutEvent.Seal seal(String owner, LayoutEvent.Sealed... sealed) {
        return new LayoutEvent.Seal(UUID.randomUUID(), owner, List.of(sealed), 3);
    }

    private static LayoutEvent.Flush flush(UUID segment) {
        return new LayoutEvent.Flush(UUID.randomUUID(), UUID.randomUUID(), List.of(segment), List.of(run(0, "01", "02")), 1);
    }

    @Test public void eventsRoundTripThroughTheirJson() {
        UUID a = UUID.randomUUID(), b = UUID.randomUUID();
        var runs = List.of(run(0, "01", "02"));
        for (LayoutEvent event : List.of(ready(a, "w"), rotate("w", b, sealed(a, 64)), rotate("w", a), seal("w", sealed(a, 64),
                LayoutEvent.Sealed.empty(b)), new LayoutEvent.Flush(UUID.randomUUID(), UUID.randomUUID(), List.of(a), runs, 7),
                new LayoutEvent.Lower(UUID.randomUUID(), UUID.randomUUID(), List.of(runs.get(0).id()), List.of(), List.of(run(1, "01", "02")), 8))) {
            assertEquals(event, LayoutEvent.decode(event.encode()));
        }
        assertThrows(IllegalArgumentException.class, () -> LayoutEvent.decode("{\"type\":\"unknown\"}"));
        assertThrows(IllegalArgumentException.class, () -> LayoutEvent.decode(ready(a, "w").encode().replace("\"owner\"", "\"extra\":1,\"owner\"")));
        // Records claimed in an empty final state, or a final length inside the header, are rejected.
        assertThrows(IllegalArgumentException.class, () -> new LayoutEvent.Sealed(a, 7, 0, 0, 0, null, null));
        assertThrows(IllegalArgumentException.class, () -> new LayoutEvent.Sealed(a, 64, 0, 0, 0, null, null));
    }

    @Test public void segmentKeyBoundsRequireExplicitFieldsAndValidateNonNullValues() {
        UUID a = UUID.randomUUID();
        var seal = seal("w", new LayoutEvent.Sealed(a, 64, 5, 1, 9, "01", "09"));
        String bounds = ",\"lower\":\"01\",\"upper\":\"09\"";
        assertTrue(seal.encode().contains(bounds));
        // Every descriptor field is required, including nullable key bounds.
        for (String field : List.of(",\"lower\":\"01\"", ",\"upper\":\"09\""))
            assertThrows(IllegalArgumentException.class, () -> LayoutEvent.decode(seal.encode().replace(field, "")));
        assertThrows(IllegalArgumentException.class, () -> LayoutEvent.decode(seal.encode().replace("\"rows\":5,", "")));
        // An unbounded side is an explicit null, never a missing field or an empty key.
        var open = seal("w", new LayoutEvent.Sealed(a, 64, 5, 1, 9, null, "09"));
        assertTrue(open.encode().contains("\"lower\":null"));
        assertEquals(open, LayoutEvent.decode(open.encode()));
        // Present bounds are ordered, nonempty lowercase hex within the descriptor limit; empty segments have none.
        for (String[] invalid : new String[][]{{"09", "01"}, {"", "09"}, {"0A", "0b"}, {"0", "09"}, {"01", "ab".repeat(1025)}})
            assertThrows(String.join(",", invalid), IllegalArgumentException.class, () -> new LayoutEvent.Sealed(a, 64, 5, 1, 9, invalid[0], invalid[1]));
        assertThrows(IllegalArgumentException.class, () -> new LayoutEvent.Sealed(a, 8, 0, 0, 0, "01", null));
        // Damaged bounds in published metadata fail decoding instead of excluding the segment.
        assertThrows(IllegalArgumentException.class, () -> LayoutEvent.decode(seal.encode().replace("\"lower\":\"01\"", "\"lower\":\"10\"")));
        assertThrows(IllegalArgumentException.class, () -> LayoutEvent.decode(seal.encode().replace("\"lower\":\"01\"", "\"lower\":7")));

        // Checkpoints enforce the same fields as events.
        var layout = Layout.EMPTY.apply(ready(a, "w")).apply(rotate("w", a)).apply(seal);
        assertEquals("09", Layout.fromLines(layout.lines()).segment(a).upper());
        for (String field : List.of(",\"lower\":\"01\"", ",\"upper\":\"09\"")) {
            var lines = layout.lines().stream().map(line -> line.replace(field, "")).toList();
            assertThrows(IllegalArgumentException.class, () -> Layout.fromLines(lines));
        }
        // Only sealed segments with records carry bounds.
        assertThrows(IllegalArgumentException.class, () -> new Layout.Segment(a, "w", Layout.State.ACTIVE, 1, 2, 0, -1, 0, 0, 0, "01", null));
    }

    @Test public void segmentsMoveFromReadyToActiveToSealedAndOut() throws IOException {
        UUID a = UUID.randomUUID(), b = UUID.randomUUID(), c = UUID.randomUUID();
        var prepared = Layout.EMPTY.apply(ready(a, "w")).apply(ready(b, "w"));
        assertTrue(prepared.segment(a).ready());
        assertThrows(IllegalArgumentException.class, () -> prepared.apply(ready(a, "w")));
        // A READY segment cannot be sealed with records or flushed, and only its writer activates it.
        assertThrows(IllegalArgumentException.class, () -> prepared.apply(seal("w", sealed(a, 64))));
        assertThrows(IllegalArgumentException.class, () -> prepared.apply(flush(a)));
        assertThrows(IllegalArgumentException.class, () -> prepared.apply(rotate("other", a)));

        var first = prepared.apply(rotate("w", a));
        assertTrue(first.segment(a).active());
        assertTrue(first.segment(b).ready());
        // One writer has one active segment: activating another must seal the first in the same event.
        assertThrows(IllegalArgumentException.class, () -> first.apply(rotate("w", b)));
        assertThrows(IllegalArgumentException.class, () -> first.apply(flush(a)));

        var rotated = first.apply(rotate("w", b, sealed(a, 64))).apply(ready(c, "w"));
        assertEquals(64, rotated.segment(a).length());
        assertTrue(rotated.segment(a).sealed());
        assertTrue(rotated.segment(b).active());
        // Sealing again with the same final state changes nothing; another final state contradicts it.
        assertEquals(64, rotated.apply(seal("w", sealed(a, 64))).segment(a).length());
        assertThrows(IllegalArgumentException.class, () -> rotated.apply(seal("w", sealed(a, 65))));
        assertThrows(IllegalArgumentException.class, () -> rotated.apply(seal("other", sealed(b, 64))));

        // Closing seals the active segment and the unused spare, which has no records.
        var closed = rotated.apply(seal("w", sealed(b, 80), LayoutEvent.Sealed.empty(c)));
        assertTrue(closed.segment(c).empty());
        assertTrue(closed.segments().stream().allMatch(Layout.Segment::sealed));

        var flushed = closed.apply(flush(a));
        assertNull(flushed.segment(a));
        assertEquals(1, flushed.level0().size());
        assertThrows(IllegalArgumentException.class, () -> flushed.apply(flush(a)));
    }

    @Test public void levelOneStaysNonoverlapping() {
        UUID segment = UUID.randomUUID();
        var l0 = run(0, "01", "05");
        var flushed = Layout.EMPTY.apply(ready(segment, "w")).apply(rotate("w", segment)).apply(seal("w", sealed(segment, 64)))
                .apply(new LayoutEvent.Flush(UUID.randomUUID(), UUID.randomUUID(), List.of(segment), List.of(l0), 1));
        var output = run(1, "01", "05");
        var lowered = flushed.apply(new LayoutEvent.Lower(UUID.randomUUID(), UUID.randomUUID(), List.of(l0.id()), List.of(), List.of(output), 1));
        assertEquals(List.of(), lowered.level0());
        assertEquals(List.of(output), lowered.level1());
        assertThrows(IllegalArgumentException.class, () -> lowered.apply(
                new LayoutEvent.Lower(UUID.randomUUID(), UUID.randomUUID(), List.of(), List.of(), List.of(run(1, "04", "09")), 1)));
        assertThrows(IllegalArgumentException.class, () -> lowered.apply(
                new LayoutEvent.Lower(UUID.randomUUID(), UUID.randomUUID(), List.of(l0.id()), List.of(), List.of(run(1, "06", "09")), 1)));
        var split = lowered.apply(new LayoutEvent.Lower(UUID.randomUUID(), UUID.randomUUID(), List.of(), List.of(output.id()),
                List.of(run(1, "01", "03"), run(1, "04", "05")), 1));
        assertEquals(2, split.level1().size());
    }

    @Test public void checkpointPagesRestoreTheLayout() {
        var layout = Layout.EMPTY;
        var ids = new java.util.ArrayList<UUID>();
        for (int i = 0; i < 5; i++) {
            ids.add(UUID.randomUUID());
            layout = layout.apply(ready(ids.get(i), "w" + i));
        }
        layout = layout.apply(rotate("w0", ids.get(0))).apply(rotate("w1", ids.get(1)))
                .apply(seal("w0", sealed(ids.get(0), 64))).apply(new LayoutEvent.Flush(UUID.randomUUID(), UUID.randomUUID(),
                List.of(ids.get(0)), List.of(run(0, "01", "02"), run(0, "03", "04")), 1));
        var restored = Layout.fromLines(layout.lines());
        assertEquals(layout, restored);
        assertEquals(9, restored.generation());
        assertTrue(restored.segment(ids.get(1)).active());
        assertTrue(restored.segment(ids.get(2)).ready());
        assertThrows(IllegalArgumentException.class, () -> Layout.fromLines(List.of("{\"other\":1}")));
        assertThrows(IllegalArgumentException.class, () -> Layout.fromLines(List.of("{\"generation\":1}",
                "{\"segment\":" + Protocol.JSON.toJson(restored.segment(ids.get(1))).replace("ACTIVE", "FULL") + "}")));
        // Level-1 lookups rely on disjoint runs, so a checkpoint holding overlapping ones is invalid.
        assertThrows(IllegalArgumentException.class, () -> Layout.fromLines(List.of("{\"generation\":1}",
                "{\"run\":" + Protocol.JSON.toJson(run(1, "01", "05")) + "}", "{\"run\":" + Protocol.JSON.toJson(run(1, "05", "09")) + "}")));
    }
}
