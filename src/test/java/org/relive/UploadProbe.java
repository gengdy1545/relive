package org.relive;

import java.io.BufferedInputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.UUID;

import static java.nio.file.StandardOpenOption.CREATE_NEW;
import static java.nio.file.StandardOpenOption.WRITE;

/** Explicit CFS-to-COS upload diagnostic with bounded-memory, full conditional range readback. */
public final class UploadProbe {
    public static void main(String[] args) throws Exception {
        if (args.length != 1 && args.length != 2)
            throw new IllegalArgumentException("FRESH_CFS_CONFIG [EXISTING_CFS_INPUT]");
        var config = StorageConfig.load(Path.of(args[0]));
        config.validateCfs();
        Path directory = Files.createDirectory(config.cfsDirectory());
        String name = UUID.randomUUID() + ".sst";
        Path file = args.length == 2 ? Path.of(args[1]).toAbsolutePath() : directory.resolve(name);
        if (args.length == 2 && (!Files.isRegularFile(file) || !Files.getFileStore(file).type().startsWith("nfs")))
            throw new IOException("Existing upload source must be a regular CFS file");
        byte[] expected = args.length == 1 ? new byte[3 * (1 << 20) + 17] : null;
        if (expected != null)
            for (int i = 0; i < expected.length; i++) expected[i] = (byte) (i ^ i >>> 9 ^ i >>> 17);
        var report = new LinkedHashMap<String, Object>();
        report.put("status", "failed");
        report.put("source", file.toString());
        report.put("object_name", name);
        report.put("scope", "Finite upload and full readback; retained CFS source, delete only this verified unpublished object");
        String before = null, after = null;
        ObjectStorage storage = null;
        try {
            if (expected != null) try (var channel = FileChannel.open(file, CREATE_NEW, WRITE)) {
                var bytes = ByteBuffer.wrap(expected);
                while (bytes.hasRemaining()) channel.write(bytes);
                channel.force(true);
            }
            TestStores.forceDirectory(directory);
            long bytes = Files.size(file);
            if (bytes < 1 || bytes > 5_000_000_000L) throw new IOException("Unsupported diagnostic input size");
            report.put("bytes", bytes);
            report.put("sha256", sourceDigest(file));
            storage = new ObjectStorage(config);
            try (var opened = storage) {
                report.put("before_upload", storage.io());
                before = Files.readString(Path.of("/proc/self/mountstats"));
                long start = System.nanoTime();
                storage.upload(name, file);
                report.put("upload_seconds", (System.nanoTime() - start) / 1e9);
                report.put("after_upload", storage.io());
                after = Files.readString(Path.of("/proc/self/mountstats"));
                long checkStart = System.nanoTime();
                String verified = verify(storage, name, file, bytes);
                if (!verified.equals(report.get("sha256"))) throw new AssertionError("Upload source changed");
                report.put("readback_seconds", (System.nanoTime() - checkStart) / 1e9);
                storage.delete(name);
                report.put("after_verified_delete", storage.io());
            }
            report.put("status", "passed");
        } catch (Throwable error) {
            report.put("first_error", error.toString());
            throw error;
        } finally {
            if (storage != null) {
                report.put("final_io", storage.io());
            }
            if (before != null && after == null) after = Files.readString(Path.of("/proc/self/mountstats"));
            if (before != null) Files.writeString(directory.resolve("mountstats-before-upload.txt"), before);
            if (after != null) Files.writeString(directory.resolve("mountstats-after-upload.txt"), after);
            Files.writeString(directory.resolve("report.json"),
                    new com.google.gson.GsonBuilder().setPrettyPrinting().create().toJson(report) + "\n");
        }
    }

    private static String sourceDigest(Path file) throws Exception {
        var digest = java.security.MessageDigest.getInstance("SHA-256");
        try (var source = Files.newInputStream(file)) {
            byte[] buffer = new byte[1 << 20];
            for (int count; (count = source.read(buffer)) != -1;) digest.update(buffer, 0, count);
        }
        return java.util.HexFormat.of().formatHex(digest.digest());
    }

    static String verify(ObjectStorage storage, String name, Path file, long bytes) throws Exception {
        var digest = java.security.MessageDigest.getInstance("SHA-256");
        try (var source = new BufferedInputStream(Files.newInputStream(file), 1 << 20);
                var input = storage.open(name, bytes)) {
            for (long offset = 0; offset < bytes; offset += 1 << 20) {
                int length = (int) Math.min(1 << 20, bytes - offset);
                byte[] expected = source.readNBytes(length);
                byte[] actual = input.read(length, offset).array();
                if (expected.length != length || !Arrays.equals(expected, actual))
                    throw new AssertionError("Object bytes differ at " + offset);
                digest.update(actual);
            }
            if (source.read() != -1) throw new AssertionError("Upload source grew");
        }
        return java.util.HexFormat.of().formatHex(digest.digest());
    }
}
