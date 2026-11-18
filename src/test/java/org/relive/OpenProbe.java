package org.relive;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import static org.relive.TestStores.collect;

/** Read-only cold metadata diagnostic on a stopped index; never a Trace correctness certificate. */
public final class OpenProbe {
    static void measure(IndexStore store, Protocol.Read request, LinkedHashMap<String, Object> report) throws Exception {
        var observations = new java.util.ArrayList<Object>(); report.put("concurrent_stats", observations);
        var reader = Executors.newSingleThreadExecutor(work -> new Thread(work, "relive-cold-reader"));
        long begin;
        try {
            report.put("before", store.stats());
            begin = System.nanoTime();
            var cold = reader.submit(() -> collect(store, request));
            Thread.sleep(100);
            while (!cold.isDone()) {
                if (System.nanoTime() - begin > TimeUnit.SECONDS.toNanos(60)) throw new java.io.IOException("Cold read exceeded 60 seconds");
                long wait = System.nanoTime();
                try { store.stats(); observations.add(java.util.Map.of("seconds", (System.nanoTime() - wait) / 1e9, "status", "passed")); }
                catch (java.io.IOException error) { observations.add(java.util.Map.of("seconds", (System.nanoTime() - wait) / 1e9, "error", error.toString())); }
                Thread.sleep(25);
            }
            var answer = cold.get(60, TimeUnit.SECONDS);
            report.put("cold_read_and_observation_seconds", (System.nanoTime() - begin) / 1e9);
            report.put("answer", answer);
            report.put("after_cold", store.stats());
            begin = System.nanoTime();
            if (!answer.equals(collect(store, request))) throw new AssertionError("Warm read changed without writes");
            report.put("warm_read_seconds", (System.nanoTime() - begin) / 1e9);
            report.put("after_warm", store.stats());
        } finally { reader.shutdownNow(); }
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 2) throw new IllegalArgumentException("EXISTING_CFS_CONFIG FRESH_REPORT");
        Path output = Path.of(args[1]);
        if (Files.exists(output)) throw new IllegalArgumentException("Report already exists");
        var config = StorageConfig.load(Path.of(args[0])); config.validateCfs();
        byte[] layout = Files.readAllBytes(config.cfsDirectory().resolve("layout"));
        Path journal = config.cfsDirectory().resolve("journal");
        long journalBytes = Files.size(journal);
        var journalTime = Files.getLastModifiedTime(journal);
        Layout inventory;
        long published;
        try (var metadata = new Metadata(config.cfsDirectory())) {
            inventory = metadata.layout();
            published = metadata.journalEnd();
        }
        if (published != journalBytes
                || inventory.runs().stream().filter(run -> run.level() == 0).count() >= 4)
            throw new IllegalArgumentException("Recovery or automatic compaction may change this state; use a drained input");
        // Valid hex rows cost at most 16 times their journal JSON; reject any possible replay flush.
        long tail = journalBytes - inventory.position();
        long memoryLimit = Long.getLong("relive.memtable.bytes", 4L << 20);
        if (tail < 0 || tail >= memoryLimit / 16)
            throw new IllegalArgumentException("Journal tail may force a write during open; larger explicit memory budget required");
        var selected = inventory.runs().stream().filter(run -> run.level() == 1)
                .max(Comparator.comparingLong(Layout.Run::bytes)).orElseThrow();
        var request = new Protocol.Read(Long.MAX_VALUE, List.of(new Protocol.Scan(
                selected.bounds().lower(), true, selected.bounds().lower(), true, false, 1)));
        var report = new LinkedHashMap<String, Object>(); report.put("status", "failed");
        report.put("scope", "One largest-L1 lower-bound point in a stopped existing state, cold/warm process metadata and overlapping Stats waits. No mutations; returned value is observed, not an independent oracle.");
        report.put("selected_file", selected);
        long begin = System.nanoTime();
        try (var store = new IndexStore(config)) {
            report.put("open_seconds", (System.nanoTime() - begin) / 1e9);
            measure(store, request, report); report.put("status", "passed");
        } catch (Throwable error) { report.put("first_error", error.toString()); throw error; }
        finally {
            boolean unchanged = java.util.Arrays.equals(layout, Files.readAllBytes(config.cfsDirectory().resolve("layout")))
                    && journalBytes == Files.size(journal) && journalTime.equals(Files.getLastModifiedTime(journal));
            report.put("persistent_state_unchanged", unchanged);
            if (!unchanged) report.put("status", "failed");
            Files.writeString(output, Protocol.JSON.toJson(report) + "\n", java.nio.file.StandardOpenOption.CREATE_NEW);
            if (!unchanged) throw new AssertionError("Read-only diagnostic changed persistent state");
        }
    }
}
