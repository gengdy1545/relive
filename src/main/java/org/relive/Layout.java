package org.relive;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;

import static java.nio.file.StandardCopyOption.*;
import static java.nio.file.StandardOpenOption.*;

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
    record Envelope(String body, String sha256) {}
    static Layout empty() { return new Layout(0, 8, 0, 0, 0, 0, List.of()); }

    static Layout load(Path directory) throws IOException {
        Path path = directory.resolve("layout");
        if (!Files.exists(path)) return empty();
        if (Files.size(path) > Protocol.MAX_BYTES) throw new IOException("Layout exceeds 8 MiB; compact runs");
        try {
            var envelope = Protocol.JSON.fromJson(Files.readString(path), Envelope.class);
            if (envelope == null || envelope.body() == null || !hash(envelope.body()).equals(envelope.sha256()))
                throw new IOException("Layout checksum failed");
            Layout result = Protocol.JSON.fromJson(envelope.body(), Layout.class);
            if (result == null) throw new IOException("Missing layout");
            return result;
        } catch (RuntimeException invalid) {
            throw new IOException("Invalid layout", invalid);
        }
    }

    void save(Path directory) throws IOException {
        String body = Protocol.JSON.toJson(this);
        byte[] bytes = Protocol.JSON.toJson(new Envelope(body, hash(body))).getBytes(StandardCharsets.UTF_8);
        if (bytes.length > Protocol.MAX_BYTES) throw new IOException("Layout exceeds 8 MiB; compact runs");
        Path temporary = directory.resolve(UUID.randomUUID() + ".layout");
        try (var channel = FileChannel.open(temporary, CREATE_NEW, WRITE)) {
            ByteBuffer buffer = ByteBuffer.wrap(bytes);
            while (buffer.hasRemaining()) channel.write(buffer);
            channel.force(true);
        }
        Files.move(temporary, directory.resolve("layout"), ATOMIC_MOVE, REPLACE_EXISTING);
        force(directory);
    }

    static void force(Path path) throws IOException {
        try (var channel = FileChannel.open(path, READ)) { channel.force(true); }
    }

    static String hash(String text) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(text.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException impossible) {
            throw new AssertionError(impossible);
        }
    }
}
