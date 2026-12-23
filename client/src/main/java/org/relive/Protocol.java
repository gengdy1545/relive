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
            .registerTypeAdapter(Layout.Run.class, new Layout.RunSerializer())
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
    /** The number of rows in an acknowledged write. */
    public record Ack(int rows) {}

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
                if (record == Layout.Run.class && field.getName().equals("tailBytes") && member == null) continue;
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
