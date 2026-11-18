package org.relive;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.concurrent.TimeUnit;

/** Finite engine insertion diagnostic: all source versions are baseline zero, never a Trace replay. */
public final class InsertProbe {
    static String key(int number) { return "1a00" + HexFormat.of().toHexDigits(number); }
    static String value(int number) { return HexFormat.of().toHexDigits((long) number); }

    static void verify(IndexStore store, int count, int step) throws Exception {
        int[] seen = {0};
        var scan = new Protocol.Scan("1a00", true, "1a01", false, false, 0);
        store.stream(new Protocol.Read(0, List.of(scan)), new IndexStore.ReadSink() {
            public void begin(long ts, int scans) {
                if (ts != 0 || scans != 1) throw new AssertionError("Wrong snapshot or scan count");
            }
            public void entry(int scan, Protocol.Entry entry) {
                int number = step * seen[0]++;
                if (scan != 0 || !entry.equals(new Protocol.Entry(key(number), 0, value(number))))
                    throw new AssertionError("Wrong ordered key, timestamp or value at " + number);
            }
        });
        if (seen[0] != count) throw new AssertionError("Incomplete scan: " + seen[0]);
    }

    private static List<Double> insert(IndexStore store, int start, int end, int parity, int batch) throws Exception {
        var latencies = new ArrayList<Double>();
        for (int first = start; first < end;) {
            var futures = new ArrayList<java.util.concurrent.CompletableFuture<Protocol.Ack>>();
            var sizes = new ArrayList<Integer>();
            for (int client = 0; client < 4 && first < end; client++) {
                var rows = new ArrayList<Protocol.Mutation>();
                int stop = Math.min(end, first + batch);
                for (; first < stop; first++) {
                    int number = 2 * first + parity;
                    rows.add(new Protocol.Mutation(key(number), 0, value(number)));
                }
                long submitted = System.nanoTime();
                sizes.add(rows.size());
                futures.add(store.writeAsync(new Protocol.Write(rows)).whenComplete((ack, failure) -> {
                    if (failure == null) synchronized (latencies) {
                        latencies.add((System.nanoTime() - submitted) / 1e6);
                    }
                }));
            }
            for (int i = 0; i < futures.size(); i++)
                if (futures.get(i).get(60, TimeUnit.SECONDS).rows() != sizes.get(i)) throw new AssertionError("Wrong ACK");
        }
        return latencies;
    }

    static void run(IndexStore store, int keys, int batch, LinkedHashMap<String, Object> report) throws Exception {
        var empty = store.stats();
        if (empty.logicalMutationBytes() != 0 || empty.runCount() != 0)
            throw new IllegalArgumentException("Fresh empty store required");
        long begin = System.nanoTime();
        insert(store, 0, keys / 2, 0, batch); store.flush();
        insert(store, keys / 2, keys, 0, batch); store.flush();
        store.compact();
        verify(store, keys, 2);
        report.put("load_compact_verify_seconds", (System.nanoTime() - begin) / 1e9);
        report.put("before_insert", store.stats());
        begin = System.nanoTime();
        var times = insert(store, 0, keys, 1, batch);
        double seconds = (System.nanoTime() - begin) / 1e9;
        report.put("insert_ack_seconds", seconds);
        report.put("successful_mutations", keys);
        report.put("successful_mutations_per_second", keys / seconds);
        double[] sorted = times.stream().mapToDouble(Double::doubleValue).toArray(); Arrays.sort(sorted);
        report.put("batch_ack_latency_ms", java.util.Map.of("count", sorted.length,
                "p50", sorted[(sorted.length - 1) / 2], "p95", sorted[(int) Math.ceil(sorted.length * .95) - 1]));
        report.put("after_insert", store.stats());
        begin = System.nanoTime();
        store.flush();
        for (;;) {
            var stats = store.stats();
            if (stats.memoryCharge() == 0 && stats.frozenMemtables() == 0 && !stats.backgroundFlushing()
                    && !stats.backgroundCompacting() && stats.compactionEligibleBytes() == 0) {
                report.put("after_normal_drain", stats); break;
            }
            if (System.nanoTime() - begin > TimeUnit.SECONDS.toNanos(120)) throw new AssertionError("Drain timeout");
            Thread.sleep(100);
        }
        report.put("normal_drain_seconds", (System.nanoTime() - begin) / 1e9);
        begin = System.nanoTime(); verify(store, 2 * keys, 1);
        report.put("verification_seconds", (System.nanoTime() - begin) / 1e9);
        report.put("after_verification", store.stats());
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 2) throw new IllegalArgumentException("FRESH_CFS_CONFIG FRESH_REPORT");
        Path output = Path.of(args[1]);
        if (Files.exists(output)) throw new IllegalArgumentException("Report already exists");
        var report = new LinkedHashMap<String, Object>(); report.put("status", "failed");
        report.put("scope", "Engine API: 50000 even baseline keys compacted to COS, then 50000 absent interleaved keys at ts=0, four outstanding 1000-row batches. Complete ordered key/ts/value verification; no adapter or Trace throughput claim.");
        long begin = System.nanoTime();
        try (var store = new IndexStore(StorageConfig.load(Path.of(args[0])))) {
            run(store, 50_000, 1_000, report); report.put("status", "passed");
        } catch (Throwable failure) { report.put("status", "failed"); report.put("first_error", failure.toString()); throw failure; }
        finally {
            report.put("seconds", (System.nanoTime() - begin) / 1e9);
            Files.writeString(output, Protocol.JSON.toJson(report) + "\n", java.nio.file.StandardOpenOption.CREATE_NEW);
        }
    }
}
