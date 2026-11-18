package org.relive;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.Channels;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.SecureDirectoryStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Set;
import java.util.UUID;

import static java.nio.file.StandardOpenOption.*;
import static java.nio.file.LinkOption.NOFOLLOW_LINKS;

/** Atomically replaced metadata, opened relative to one durable shared directory. */
final class Metadata implements AutoCloseable {
    private record Envelope(String body, String sha256) {}

    private final SecureDirectoryStream<Path> directory;
    private final FileChannel force;

    Metadata(Path path) throws IOException {
        var opened = Files.newDirectoryStream(path);
        try {
            if (!(opened instanceof SecureDirectoryStream<Path> secure))
                throw new IOException("Metadata publication requires directory-relative filesystem operations");
            directory = secure;
            force = FileChannel.open(path, READ);
        } catch (IOException | RuntimeException error) {
            try { opened.close(); } catch (IOException close) { error.addSuppressed(close); }
            throw error;
        }
    }

    long journalEnd() throws IOException {
        try (var input = Channels.newInputStream(directory.newByteChannel(Path.of("journal.end"), Set.of(READ, NOFOLLOW_LINKS)))) {
            byte[] bytes = input.readNBytes(513);
            if (bytes.length > 512) throw new IOException("Oversized journal end");
            var envelope = Protocol.JSON.fromJson(StandardCharsets.UTF_8.newDecoder()
                    .decode(ByteBuffer.wrap(bytes)).toString(), Envelope.class);
            if (envelope == null || envelope.body() == null || !hash(envelope.body()).equals(envelope.sha256()))
                throw new IOException("Journal end checksum failed");
            long position = Long.parseLong(envelope.body());
            if (position < 8) throw new IOException("Invalid journal end");
            return position;
        } catch (RuntimeException invalid) {
            throw new IOException("Invalid journal end", invalid);
        }
    }

    void saveJournalEnd(long position) throws IOException {
        if (position < 8) throw new IllegalArgumentException("Invalid journal end");
        String body = Long.toString(position);
        byte[] bytes = Protocol.JSON.toJson(new Envelope(body, hash(body))).getBytes(StandardCharsets.UTF_8);
        publish("journal.end", bytes);
    }

    Layout layout() throws IOException {
        try (var channel = directory.newByteChannel(Path.of("layout"), Set.of(READ, NOFOLLOW_LINKS))) {
            long length = channel.size();
            if (length > Protocol.MAX_BYTES) throw new IOException("Layout exceeds 8 MiB; compact runs");
            ByteBuffer bytes = ByteBuffer.allocate((int) length);
            while (bytes.hasRemaining()) {
                int count = channel.read(bytes);
                if (count < 0) throw new java.io.EOFException("Truncated layout");
                if (count == 0) throw new IOException("Layout read made no progress");
            }
            var envelope = Protocol.JSON.fromJson(StandardCharsets.UTF_8.newDecoder().decode(bytes.flip()).toString(), Envelope.class);
            if (envelope == null || envelope.body() == null || !hash(envelope.body()).equals(envelope.sha256()))
                throw new IOException("Layout checksum failed");
            Layout result = Protocol.JSON.fromJson(envelope.body(), Layout.class);
            if (result == null) throw new IOException("Missing layout");
            return result;
        } catch (java.nio.file.NoSuchFileException missing) {
            return Layout.empty();
        } catch (RuntimeException invalid) {
            throw new IOException("Invalid layout", invalid);
        }
    }

    void saveLayout(Layout layout) throws IOException {
        String body = Protocol.JSON.toJson(layout);
        byte[] bytes = Protocol.JSON.toJson(new Envelope(body, hash(body))).getBytes(StandardCharsets.UTF_8);
        if (bytes.length > Protocol.MAX_BYTES) throw new IOException("Layout exceeds 8 MiB; compact runs");
        publish("layout", bytes);
    }

    private void publish(String name, byte[] bytes) throws IOException {
        Path temporary = Path.of(UUID.randomUUID() + ".metadata");
        try (var opened = directory.newByteChannel(temporary, Set.of(CREATE_NEW, WRITE, NOFOLLOW_LINKS))) {
            if (!(opened instanceof FileChannel channel)) throw new IOException("Metadata publication requires file force");
            ByteBuffer buffer = ByteBuffer.wrap(bytes);
            while (buffer.hasRemaining()) if (channel.write(buffer) <= 0) throw new IOException("Metadata write made no progress");
            channel.force(true);
        }
        directory.move(temporary, directory, Path.of(name));
        force();
    }

    private static String hash(String text) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(text.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException impossible) {
            throw new AssertionError(impossible);
        }
    }

    void force() throws IOException { force.force(true); }

    @Override public void close() throws IOException {
        try { directory.close(); } finally { force.close(); }
    }
}
