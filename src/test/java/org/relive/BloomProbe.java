package org.relive;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;

/** Explicit read-only filter diagnostic; generated absent keys are not a replay workload. */
public final class BloomProbe {
    static Map<String, Object> inspect(Path directory, Layout.Run descriptor, int limit) throws Exception {
        if (descriptor.level() != 0 || descriptor.bytes() > 64L << 20 || limit < 1 || limit > 100_000)
            throw new IllegalArgumentException("Expected an L0 file at most 64 MiB and 1..100000 probes");
        Path path = directory.resolve(descriptor.name());
        if (Files.size(path) != descriptor.bytes()) throw new IllegalArgumentException("L0 length differs from layout");
        var report = new LinkedHashMap<String, Object>();
        report.put("file", path.toString());
        report.put("file_bytes", descriptor.bytes());
        var candidates = new HashSet<String>();
        try (var run = new SortedRun(path)) {
            long stride = Math.max(1, (run.count() + limit - 1) / limit), rows = 0;
            var all = run.all();
            for (SortedRun.Row row; (row = all.next()) != null; rows++) {
                if (!run.mayContain(row.key())) throw new AssertionError("False negative for a stored history key");
                if (rows % stride != 0 || row.key().length() > 131070) continue;
                String candidate = row.key() + "00";
                if (candidate.compareTo(descriptor.bounds().lower()) >= 0
                        && candidate.compareTo(descriptor.bounds().upper()) <= 0) candidates.add(candidate);
            }
            if (rows != run.count()) throw new AssertionError("Incomplete file iteration");
            int proposed = candidates.size();
            // Appending a byte need not produce an absent key: remove actual matches independently.
            all = run.all();
            for (SortedRun.Row row; (row = all.next()) != null;) candidates.remove(row.key());
            if (candidates.isEmpty()) throw new IllegalArgumentException("No absent in-range keys in this file");
            long positives = candidates.stream().filter(run::mayContain).count();
            report.put("stored_rows_checked", rows);
            report.put("proposed_keys", proposed);
            report.put("actual_key_collisions_removed", proposed - candidates.size());
            report.put("absent_keys", candidates.size());
            report.put("bloom_positives_for_absent_keys", positives);
            report.put("false_positive_fraction", (double) positives / candidates.size());
            report.put("application_file_read_bytes", run.bytesRead.get());
        }
        var digest = java.security.MessageDigest.getInstance("SHA-256");
        try (var input = Files.newInputStream(path)) {
            byte[] bytes = new byte[1 << 20];
            for (int size; (size = input.read(bytes)) != -1;) digest.update(bytes, 0, size);
        }
        report.put("file_sha256", java.util.HexFormat.of().formatHex(digest.digest()));
        return report;
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 2) throw new IllegalArgumentException("EXISTING_CFS_CONFIG FRESH_REPORT");
        Path output = Path.of(args[1]);
        if (Files.exists(output)) throw new IllegalArgumentException("Report already exists");
        var config = StorageConfig.load(Path.of(args[0]));
        config.validateCfs();
        var layout = TestStores.layout(config.cfsDirectory());
        var selected = layout.runs().stream().filter(run -> run.level() == 0)
                .max(Comparator.comparingLong(Layout.Run::bytes)).orElseThrow();
        var report = new LinkedHashMap<String, Object>();
        report.put("status", "failed");
        report.put("scope", "All stored history keys checked; up to 100000 generated absent keys within this L0 range, independently excluded by full iteration. No Trace interpretation, service lookup timing or COS calls.");
        long start = System.nanoTime();
        try {
            report.putAll(inspect(config.cfsDirectory(), selected, 100_000));
            report.put("status", "passed");
        } catch (Throwable error) {
            report.put("first_error", error.toString());
            throw error;
        } finally {
            report.put("seconds", (System.nanoTime() - start) / 1e9);
            Files.writeString(output, Protocol.JSON.toJson(report) + "\n");
        }
    }
}
