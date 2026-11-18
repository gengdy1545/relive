package org.relive;

import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.UUID;

/** Explicit bounded CFS write-granularity diagnostic; no Trace interpretation or COS publication. */
public final class SortedWriteProbe {
    private static final int ROWS = 50_000;

    private static SortedRun.Row row(int i) {
        return new SortedRun.Row(String.format("%08x", i), i % 5,
                i % 17 == 0 ? null : i % 13 == 0 ? "" : String.format("%016x", i));
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 1) throw new IllegalArgumentException("FRESH_CFS_CONFIG");
        var config = StorageConfig.load(Path.of(args[0]));
        config.validateCfs();
        Path directory = Files.createDirectory(config.cfsDirectory());
        Path file = directory.resolve(UUID.randomUUID() + ".sst");
        var report = new LinkedHashMap<String, Object>();
        report.put("status", "failed");
        report.put("rows", ROWS);
        report.put("scope", "Finite sorted-file write and full row verification; no service ACK, COS, or sustainable throughput claim");
        String before = Files.readString(Path.of("/proc/self/mountstats"));
        String after = null, afterRead = null;
        try {
            int[] next = {0};
            long start = System.nanoTime();
            var run = SortedRun.write(file, () -> next[0] < ROWS ? row(next[0]++) : null, ROWS, 0);
            report.put("write_seconds", (System.nanoTime() - start) / 1e9);
            report.put("bytes", run.bytes());
            after = Files.readString(Path.of("/proc/self/mountstats"));
            start = System.nanoTime();
            try (var input = new SortedRun(file)) {
                var rows = input.all();
                for (int i = 0; i < ROWS; i++)
                    if (!row(i).equals(rows.next())) throw new AssertionError("Wrong row at " + i);
                if (rows.next() != null) throw new AssertionError("Extra row");
            }
            report.put("verify_seconds", (System.nanoTime() - start) / 1e9);
            afterRead = Files.readString(Path.of("/proc/self/mountstats"));
            var digest = MessageDigest.getInstance("SHA-256");
            try (var input = Files.newInputStream(file)) {
                byte[] buffer = new byte[1 << 20];
                for (int n; (n = input.read(buffer)) != -1;) digest.update(buffer, 0, n);
            }
            report.put("file_sha256", HexFormat.of().formatHex(digest.digest()));
            report.put("status", "passed");
        } catch (Throwable error) {
            report.put("first_error", error.toString());
            throw error;
        } finally {
            Files.writeString(directory.resolve("mountstats-before-write.txt"), before);
            if (after != null) Files.writeString(directory.resolve("mountstats-after-write.txt"), after);
            if (afterRead != null) Files.writeString(directory.resolve("mountstats-after-read.txt"), afterRead);
            Files.writeString(directory.resolve("report.json"),
                    new com.google.gson.GsonBuilder().setPrettyPrinting().create().toJson(report) + "\n");
        }
    }
}
