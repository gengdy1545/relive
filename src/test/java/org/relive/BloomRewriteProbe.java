package org.relive;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.UUID;

/** Copies one bounded L0 input for a filter-size comparison; never publishes an index file. */
public final class BloomRewriteProbe {
    static Layout.Run copy(Path source, Layout.Run descriptor, Path target) throws Exception {
        if (descriptor.level() != 0 || descriptor.bytes() > 64L << 20 || Files.size(source) != descriptor.bytes())
            throw new IllegalArgumentException("Expected an unchanged L0 input at most 64 MiB");
        Layout.Run copied;
        try (var input = new SortedRun(source)) {
            copied = SortedRun.write(target, input.all(), input.count(), 0);
        }
        try (var before = new SortedRun(source); var after = new SortedRun(target)) {
            var left = before.all(); var right = after.all();
            for (SortedRun.Row row; (row = left.next()) != null;)
                if (!row.equals(right.next())) throw new AssertionError("Rewritten history differs");
            if (right.next() != null) throw new AssertionError("Rewritten file has additional rows");
        }
        return copied;
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 2) throw new IllegalArgumentException("EXISTING_CFS_CONFIG FRESH_CFS_OUTPUT_DIRECTORY");
        var config = StorageConfig.load(Path.of(args[0])); config.validateCfs();
        var selected = TestStores.layout(config.cfsDirectory()).runs().stream().filter(run -> run.level() == 0)
                .max(Comparator.comparingLong(Layout.Run::bytes)).orElseThrow();
        Path requested = Path.of(args[1]).toAbsolutePath();
        var sourceStore = Files.getFileStore(config.cfsDirectory());
        var outputStore = Files.getFileStore(requested.getParent());
        if (!sourceStore.type().equals(outputStore.type()) || !sourceStore.name().equals(outputStore.name()))
            throw new IllegalArgumentException("Output must use the configured CFS filesystem");
        Path output = Files.createDirectory(requested);
        var report = new LinkedHashMap<String, Object>(); report.put("status", "failed");
        report.put("scope", "Unpublished rewritten L0; compare every key/ts/value including tombstones with source, then independent absent-key probe. No service throughput or COS calls.");
        report.put("source_file", config.cfsDirectory().resolve(selected.name()).toString());
        report.put("source_bytes", selected.bytes());
        long start = System.nanoTime();
        try {
            var copied = copy(config.cfsDirectory().resolve(selected.name()), selected, output.resolve(UUID.randomUUID() + ".sst"));
            report.put("copy_and_exact_verification_seconds", (System.nanoTime() - start) / 1e9);
            report.putAll(BloomProbe.inspect(output, copied, 100_000)); report.put("status", "passed");
        } catch (Throwable error) { report.put("first_error", error.toString()); throw error; }
        finally {
            report.put("seconds", (System.nanoTime() - start) / 1e9);
            Files.writeString(output.resolve("report.json"), Protocol.JSON.toJson(report) + "\n");
        }
    }
}
