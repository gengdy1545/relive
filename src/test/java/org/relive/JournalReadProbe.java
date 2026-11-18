package org.relive;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import static org.relive.TestStores.collect;
import static org.relive.TestStores.writeAndWait;

/** Fixed finite concurrent point reads, with exact historical values; not a Trace benchmark. */
public final class JournalReadProbe {
    private static void verify(IndexStore store, int key, long ts) throws Exception {
        String encoded = String.format("%04x", key);
        var scan = new Protocol.Scan(encoded, true, encoded, true, false, 1);
        var expected = new Protocol.Entry(encoded, ts < 20 ? 10 : 20, ts < 20 ? "aa" : "bb");
        if (!collect(store, new Protocol.Read(ts, List.of(scan))).scans().equals(List.of(List.of(expected))))
            throw new AssertionError("Wrong key, version or value: " + encoded + " at " + ts);
    }

    private static Object phase(IndexStore store, int clients) throws Exception {
        var pool = Executors.newFixedThreadPool(clients);
        var ready = new CountDownLatch(clients);
        var go = new CountDownLatch(1);
        var futures = new ArrayList<java.util.concurrent.Future<double[]>>();
        try {
            for (int client = 0; client < clients; client++) {
                int key = client;
                futures.add(pool.submit(() -> {
                    ready.countDown();
                    if (!go.await(5, TimeUnit.SECONDS)) throw new AssertionError("Start gate timed out");
                    double[] times = new double[16];
                    for (int i = 0; i < times.length; i++) {
                        long begin = System.nanoTime();
                        verify(store, key, i % 2 == 0 ? 15 : 25);
                        times[i] = (System.nanoTime() - begin) / 1e6;
                    }
                    return times;
                }));
            }
            if (!ready.await(5, TimeUnit.SECONDS)) throw new AssertionError("Readers did not start");
            String before = Files.readString(Path.of("/proc/self/mountstats"));
            long begin = System.nanoTime(), deadline = begin + TimeUnit.SECONDS.toNanos(120);
            go.countDown();
            double[] latencies = new double[clients * 16];
            int offset = 0;
            for (var future : futures) {
                double[] times = future.get(Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
                System.arraycopy(times, 0, latencies, offset, times.length);
                offset += times.length;
            }
            double seconds = (System.nanoTime() - begin) / 1e9;
            Arrays.sort(latencies);
            return java.util.Map.of("clients", clients, "operations", latencies.length, "seconds", seconds,
                    "operations_per_second", latencies.length / seconds,
                    "p50_ms", latencies[latencies.length / 2], "p99_ms", latencies[(int) (latencies.length * .99)],
                    "mountstats_before", before, "mountstats_after", Files.readString(Path.of("/proc/self/mountstats")));
        } finally { go.countDown(); pool.shutdownNow(); }
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 2) throw new IllegalArgumentException("FRESH_CFS_CONFIG FRESH_REPORT");
        var config = StorageConfig.load(Path.of(args[0]));
        Path report = Path.of(args[1]);
        if (Files.exists(report) || Files.exists(config.cfsDirectory()))
            throw new IllegalArgumentException("Fresh state and report required");
        var result = new LinkedHashMap<String, Object>();
        result.put("scope", "engine API, 64 keys, two historical values, fitting Memtable; no HTTP, L1 or Trace replay");
        try (var store = new IndexStore(config)) {
            var rows = new ArrayList<Protocol.Mutation>();
            for (int i = 0; i < 64; i++) for (long ts : new long[]{10, 20})
                rows.add(new Protocol.Mutation(String.format("%04x", i), ts, ts == 10 ? "aa" : "bb"));
            if (writeAndWait(store, new Protocol.Write(rows)).rows() != 128) throw new AssertionError("Incomplete ACK");
            verify(store, 0, 15);
            result.put("four_readers", phase(store, 4));
            result.put("sixty_four_readers", phase(store, 64));
            result.put("stats", store.stats());
            result.put("status", "passed");
        } finally {
            Files.writeString(report, Protocol.JSON.toJson(result), java.nio.file.StandardOpenOption.CREATE_NEW);
        }
    }
}
