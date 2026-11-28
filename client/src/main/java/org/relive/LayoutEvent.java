package org.relive;

import com.google.gson.JsonParser;

import java.util.List;
import java.util.UUID;

/**
 * One immutable change of a shard's files. The events of a shard form a contiguous log, one per
 * layout generation; content growth of an active segment is not an event.
 */
sealed interface LayoutEvent permits LayoutEvent.Ready, LayoutEvent.Rotate, LayoutEvent.Seal, LayoutEvent.Flush,
        LayoutEvent.Lower {
    /** Identifies this event for duplicate detection when a publication's outcome is unknown. */
    UUID id();

    /**
     * A segment's final durable length and the statistics of every record within it; it never changes again. See
     * {@link Layout.Segment} for their meaning; an empty segment has no key bounds.
     */
    record Sealed(UUID segment, long length, long rows, long minTs, long maxTs,
                  @Protocol.Optional String lower, @Protocol.Optional String upper) {
        public Sealed {
            if (segment == null || length < SegmentFormat.HEADER_BYTES || rows < 0 || minTs < 0 || maxTs < minTs
                    || rows == 0 && (length != SegmentFormat.HEADER_BYTES || minTs != 0 || maxTs != 0 || lower != null || upper != null))
                throw new IllegalArgumentException("Invalid sealed segment");
            Layout.bounds(lower, upper);
        }

        /** A spare that never received a record. */
        static Sealed empty(UUID segment) { return new Sealed(segment, SegmentFormat.HEADER_BYTES, 0, 0, 0, null, null); }
    }

    /** A created and forced segment file joins the layout as READY; readers skip it until it is activated. */
    record Ready(UUID id, UUID segment, String owner, long at) implements LayoutEvent {}

    /**
     * One writer's switch: its listed segments are sealed and one of its READY segments becomes ACTIVE, atomically.
     * Nothing is appended to the activated segment before this event is in the log.
     */
    record Rotate(UUID id, String owner, List<Sealed> sealed, UUID activated, long at) implements LayoutEvent {
        public Rotate { sealed = List.copyOf(sealed); }
    }

    /** One writer seals its listed segments without activating another, as when it closes. */
    record Seal(UUID id, String owner, List<Sealed> sealed, long at) implements LayoutEvent {
        public Seal { sealed = List.copyOf(sealed); }
    }

    /** Sealed segments are replaced by level-0 SSTs. */
    record Flush(UUID id, UUID task, List<UUID> segments, List<Layout.Run> outputs, long at) implements LayoutEvent {
        public Flush { segments = List.copyOf(segments); outputs = List.copyOf(outputs); }
    }

    /** Level-0 and level-1 SSTs are replaced by nonoverlapping level-1 SSTs. */
    record Lower(UUID id, UUID task, List<UUID> level0, List<UUID> level1, List<Layout.Run> outputs, long at)
            implements LayoutEvent {
        public Lower {
            level0 = List.copyOf(level0);
            level1 = List.copyOf(level1);
            outputs = List.copyOf(outputs);
        }
    }

    default String encode() {
        var object = Protocol.JSON.toJsonTree(this).getAsJsonObject();
        object.addProperty("type", getClass().getSimpleName().toLowerCase(java.util.Locale.ROOT));
        return Protocol.JSON.toJson(object);
    }

    static LayoutEvent decode(String json) {
        var object = JsonParser.parseString(json).getAsJsonObject();
        var type = object.remove("type");
        if (type == null || !type.isJsonPrimitive()) throw new IllegalArgumentException("Layout event has no type");
        String body = Protocol.JSON.toJson(object);
        return switch (type.getAsString()) {
            case "ready" -> Protocol.decode(body, Ready.class);
            case "rotate" -> Protocol.decode(body, Rotate.class);
            case "seal" -> Protocol.decode(body, Seal.class);
            case "flush" -> Protocol.decode(body, Flush.class);
            case "lower" -> Protocol.decode(body, Lower.class);
            default -> throw new IllegalArgumentException("Unknown layout event " + type.getAsString());
        };
    }
}
