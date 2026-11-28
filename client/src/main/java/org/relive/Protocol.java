package org.relive;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonElement;
import com.google.gson.Strictness;

import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Type;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.Arrays;

/** Versioned ordered KV requests; the caller owns transaction outcomes and safe read timestamps. */
public final class Protocol {
    public static final int MAX_BYTES = 8 * 1024 * 1024;
    public static final Gson JSON = new GsonBuilder().setStrictness(Strictness.STRICT)
            .disableHtmlEscaping().serializeNulls().create();

    private Protocol() {}

    /** Null is an explicit logical tombstone; an empty string is a live empty value. */
    public record Mutation(String key, long ts, String value) {
        public Mutation {
            hex(key, false, 131072);
            if (ts < 0) throw new IllegalArgumentException("Timestamp must be nonnegative");
            if (value != null) hex(value, true, 131072);
        }
    }
    public record Write(List<Mutation> rows) {
        public Write {
            if (rows == null || rows.isEmpty() || rows.size() > 10000)
                throw new IllegalArgumentException("A write requires 1..10000 rows");
            rows = List.copyOf(rows);
        }
    }
    /**
     * The layout generation at which the segment holding an acknowledged write was activated, in one index (named by
     * its catalog's storage identity) and shard. A layout that applied every event through this generation lists the
     * segment, as ACTIVE or SEALED, or the SSTs that replaced it. It proves nothing about the segment's tail.
     */
    public record Dependency(String storage, String index, String shard, long generation) {
        public Dependency {
            if (storage == null || index == null || shard == null || generation < 1)
                throw new IllegalArgumentException("Invalid layout dependency");
        }

        /** The later of two dependencies of one index and shard; null stands for none. */
        public static Dependency max(Dependency a, Dependency b) {
            if (a == null) return b;
            if (b == null) return a;
            if (!a.storage.equals(b.storage) || !a.index.equals(b.index) || !a.shard.equals(b.shard))
                throw new IllegalArgumentException("Dependencies of different indexes or shards do not combine");
            return a.generation >= b.generation ? a : b;
        }
    }

    /** {@code dependency} is null only for acknowledgements of writers that do not report it. */
    public record Ack(int rows, @Optional Dependency dependency) {
        public Ack(int rows) { this(rows, null); }
    }

    /**
     * How current a read must be.
     * <ul>
     *   <li>{@link #FRESH}: every write acknowledged before the read was issued is visible. The read waits for a head read
     *   that starts after it, and reads every active segment's tail after it.</li>
     *   <li>{@link #after}: as fresh, but the layout need only have applied the caller's dependency, the latest over every
     *   acknowledged write it depends on in this shard; a cached layout that has avoids the head read. Tails are read as
     *   for a fresh read.</li>
     *   <li>{@link #observed}: a cached layout whose head read began at most {@code maxStalenessMillis} ago, capped at
     *   the client's {@code layout_max_age_ms}, and per active segment one bound fixed before reading from what this host
     *   already knows: a local writer's durable end, else the file size this host caches. Only complete, checked records
     *   before the bound count, and the bound never grows to cover appends that arrive during the read. Writes
     *   acknowledged before the read may be missing, including whole segments activated after its layout; what it
     *   returns is a consistent read of the prefixes it chose, not a snapshot of any earlier moment of the index. A
     *   record whose write had an unknown outcome is treated as by a fresh read, until a layout the reader takes shows
     *   the seal that excludes it.</li>
     * </ul>
     */
    public record Consistency(String kind, long maxStalenessMillis, Dependency dependency) {
        public static final Consistency FRESH = new Consistency("fresh", 0, null);

        public Consistency {
            if (!java.util.Set.of("fresh", "after", "observed").contains(kind) || maxStalenessMillis < 0
                    || kind.equals("after") != (dependency != null))
                throw new IllegalArgumentException("Invalid read consistency");
        }

        public static Consistency after(Dependency dependency) { return new Consistency("after", 0, dependency); }
        public static Consistency observed(long maxStalenessMillis) { return new Consistency("observed", maxStalenessMillis, null); }
    }

    public record Scan(String lower, boolean lowerInclusive, String upper, boolean upperInclusive,
                       boolean descending, long limit) {
        public Scan {
            if (lower != null) hex(lower, false, 131072);
            if (upper != null) hex(upper, false, 131072);
            if (lower != null && upper != null && lower.compareTo(upper) > 0)
                throw new IllegalArgumentException("Lower bound exceeds upper bound");
            if (limit < 0) throw new IllegalArgumentException("Limit must be nonnegative; zero is unbounded");
        }

        boolean point() {
            return lower != null && lower.equals(upper) && lowerInclusive && upperInclusive;
        }
    }
    public record Read(long ts, List<Scan> scans) {
        public Read {
            if (ts < 0) throw new IllegalArgumentException("Read timestamp must be nonnegative");
            if (scans == null || scans.isEmpty() || scans.size() > 32)
                throw new IllegalArgumentException("A read requires 1..32 scans");
            scans = List.copyOf(scans);
        }
    }
    public record Entry(String key, long ts, String value) {}

    /** A record component that earlier metadata may lack; an absent value decodes as null. */
    @java.lang.annotation.Retention(java.lang.annotation.RetentionPolicy.RUNTIME)
    @java.lang.annotation.Target(java.lang.annotation.ElementType.RECORD_COMPONENT)
    @interface Optional {}

    /** Reject missing/obsolete fields and numeric coercion before Gson constructs request records. */
    static <T> T decode(String json, Class<T> type) {
        try {
            JsonElement tree = JSON.fromJson(json, JsonElement.class);
            if (tree == null || tree.isJsonNull()) throw new IllegalArgumentException("Missing request");
            check(tree, type);
            return JSON.fromJson(tree, type);
        } catch (RuntimeException invalid) {
            throw new IllegalArgumentException("Malformed or invalid " + type.getSimpleName(), invalid);
        }
    }
    private static void check(JsonElement value, Type type) {
        if (value == null) throw new IllegalArgumentException("Missing field");
        if (value.isJsonNull()) {
            if (type != String.class) throw new IllegalArgumentException("Null required field");
        } else if (type instanceof ParameterizedType list && list.getRawType() == List.class) {
            for (var member : value.getAsJsonArray()) check(member, list.getActualTypeArguments()[0]);
        } else if (type instanceof Class<?> record && record.isRecord()) {
            var object = value.getAsJsonObject();
            Set<String> fields = Arrays.stream(record.getRecordComponents()).map(c -> c.getName()).collect(Collectors.toSet());
            if (!fields.containsAll(object.keySet())) throw new IllegalArgumentException("Unexpected fields");
            for (var field : record.getRecordComponents()) {
                var member = object.get(field.getName());
                if (member == null && field.isAnnotationPresent(Optional.class) && !field.getType().isPrimitive()) continue;
                check(member, field.getGenericType());
            }
        } else if (type == long.class || type == int.class) {
            var number = value.getAsJsonPrimitive();
            if (!number.isNumber() || !number.getAsString().matches("-?[0-9]+"))
                throw new IllegalArgumentException("Expected integer");
            if (type == long.class) number.getAsBigInteger().longValueExact();
            else number.getAsBigInteger().intValueExact();
        } else if (type == boolean.class) {
            if (!value.getAsJsonPrimitive().isBoolean()) throw new IllegalArgumentException("Expected boolean");
        } else if (type == String.class && !value.getAsJsonPrimitive().isString()) {
            throw new IllegalArgumentException("Expected string");
        }
    }

    static void hex(String value, boolean emptyAllowed, int maximum) {
        if (value == null || (!emptyAllowed && value.isEmpty()) || value.length() > maximum
                || (value.length() & 1) != 0
                || !value.chars().allMatch(c -> c >= '0' && c <= '9' || c >= 'a' && c <= 'f'))
            throw new IllegalArgumentException("Keys and values require bounded lowercase hexadecimal bytes");
    }
}
