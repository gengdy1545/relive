package org.relive;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/** Finite versioned-KV diagnostic with a caller-side oracle, not a Trace or saturation benchmark. */
public final class PublicationProbe {
    private final TestHttpClient[] clients;
    private final MessageDigest identity = MessageDigest.getInstance("SHA-256");
    private final TreeMap<String, TreeMap<Long, String>> expected = new TreeMap<>();
    private long logicalBytes;

    private PublicationProbe(String a, String b) throws Exception {
        clients = new TestHttpClient[]{new TestHttpClient(URI.create(a)), new TestHttpClient(URI.create(b))};
    }
    private static String key(int namespace, int i) { return String.format("%02x%08x", namespace, i); }
    private static String value(int i) { return String.format("%08x", i).repeat(16); }
    private void write(int writer, List<Protocol.Mutation> rows) throws Exception {
        var request = new Protocol.Write(rows);
        identity.update(Protocol.JSON.toJson(request).getBytes(StandardCharsets.UTF_8)); identity.update((byte)'\n');
        for (var row : rows) logicalBytes += Protocol.JSON.toJson(row).getBytes(StandardCharsets.UTF_8).length;
        if (clients[writer].write(request).rows() != rows.size()) throw new AssertionError("Wrong write acknowledgment");
        for (var row : rows) expected.computeIfAbsent(row.key(), k -> new TreeMap<>()).put(row.ts(), row.value());
    }
    private Protocol.Read query(int first, int last, long ts) {
        var scans = new ArrayList<Protocol.Scan>();
        for (int namespace = 1; namespace <= 2; namespace++)
            scans.add(new Protocol.Scan(key(namespace, first), true, key(namespace, last), true, false, 0));
        return new Protocol.Read(ts, scans);
    }
    private List<List<Protocol.Entry>> answers(Protocol.Read request) {
        var results = new ArrayList<List<Protocol.Entry>>();
        for (var scan : request.scans()) {
            var rows = new ArrayList<Protocol.Entry>();
            for (var entry : expected.subMap(scan.lower(), true, scan.upper(), true).entrySet()) {
                var version = entry.getValue().floorEntry(request.ts());
                if (version != null && version.getValue() != null)
                    rows.add(new Protocol.Entry(entry.getKey(), version.getKey(), version.getValue()));
            }
            results.add(rows);
        }
        return results;
    }
    static void check(TestStores.Results actual, long ts, List<List<Protocol.Entry>> expected) {
        if (actual.ts() != ts || !actual.scans().equals(expected)) throw new AssertionError("Incorrect query result at " + ts);
    }

    private static Object control(String url, String path, boolean post) throws Exception {
        var request = HttpRequest.newBuilder(URI.create(url + path)).timeout(Duration.ofSeconds(30));
        if (post) request.POST(HttpRequest.BodyPublishers.noBody());
        var response = HttpClient.newHttpClient().send(request.build(), HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() != 200) throw new AssertionError(response.body());
        return Protocol.JSON.fromJson(response.body(), Object.class);
    }

    private static Map<String, Double> latency(long[] values) {
        Arrays.sort(values);
        var result = new LinkedHashMap<String, Double>();
        result.put("p50_ms", values[(values.length - 1) / 2] / 1e6);
        result.put("p95_ms", values[(int)Math.ceil(values.length * .95) - 1] / 1e6);
        result.put("p99_ms", values[(int)Math.ceil(values.length * .99) - 1] / 1e6);
        return result;
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 5) throw new IllegalArgumentException("URL_A URL_B OUTPUT MAINTENANCE_BOOLEAN KEYS_PER_NAMESPACE");
        int keys = Integer.parseInt(args[4]);
        if (keys != 32 && keys != 512) throw new IllegalArgumentException("Keys per namespace must be 32 or 512");
        var probe = new PublicationProbe(args[0], args[1]);
        Path output = Path.of(args[2]);
        if (Files.exists(output)) throw new IllegalArgumentException("Output already exists");
        boolean maintenance = Boolean.parseBoolean(args[3]);
        var report = new LinkedHashMap<String, Object>();
        long started = System.nanoTime();
        int batchSize = Math.min(32, keys / 2);
        for (int first = 0; first < keys; first += batchSize) {
            var rows = new ArrayList<Protocol.Mutation>();
            for (int i = first; i < first + batchSize; i++) for (int namespace = 1; namespace <= 2; namespace++)
                rows.add(new Protocol.Mutation(key(namespace, i), 0, value(i)));
            probe.write((first / batchSize) & 1, rows);
            // Even the small diagnostic must update an existing COS L1, not just a Memtable.
            if (maintenance && first + batchSize == keys / 2) control(args[0], "/flush", true);
        }
        report.put("load_seconds", (System.nanoTime() - started) / 1e9);
        report.put("load_logical_bytes", probe.logicalBytes);
        if (maintenance) {
            control(args[0], "/flush", true); control(args[0], "/compact", true);
            report.put("loaded_stats", control(args[0], "/stats", false));
        }
        // Hand-checkable counterexample: arrival 40,10,30(delete),20 must still be read in timestamp order.
        for (long ts : new long[]{40, 10, 30, 20})
            probe.write(0, List.of(new Protocol.Mutation("ff01", ts, ts == 30 ? null : ts == 40 ? "cc" : ts == 20 ? "bb" : "aa")));
        for (long ts : new long[]{0, 15, 25, 35, 45}) {
            var read = new Protocol.Read(ts, List.of(new Protocol.Scan("ff01", true, "ff01", true, false, 1)));
            List<Protocol.Entry> expected = ts == 0 || ts == 35 ? List.of()
                    : List.of(new Protocol.Entry("ff01", ts == 15 ? 10 : ts == 25 ? 20 : 40, ts == 15 ? "aa" : ts == 25 ? "bb" : "cc"));
            check(probe.clients[1].read(read), ts, List.of(expected));
        }
        long beforeBytes = probe.logicalBytes;
        long[] writes = new long[keys], reads = new long[keys];
        started = System.nanoTime();
        for (int i = 0; i < keys; i++) {
            int selected = (i * 37) % keys;
            long ts = keys - i;
            var rows = new ArrayList<Protocol.Mutation>();
            for (int namespace = 1; namespace <= 2; namespace++)
                rows.add(new Protocol.Mutation(key(namespace, selected), ts, i % 37 == 0 ? null : value(i + keys)));
            long begin = System.nanoTime(); probe.write(i & 1, rows); writes[i] = System.nanoTime() - begin;
            var query = probe.query(selected, Math.min(keys - 1, selected + 3), ts);
            begin = System.nanoTime(); var result = probe.clients[1 - (i & 1)].read(query); reads[i] = System.nanoTime() - begin;
            check(result, ts, probe.answers(query));
        }
        double seconds = (System.nanoTime() - started) / 1e9;
        report.put("work_seconds", seconds); report.put("write_batches_per_second", keys / seconds);
        report.put("write", latency(writes)); report.put("read", latency(reads));
        report.put("work_logical_bytes", probe.logicalBytes - beforeBytes);
        if (maintenance) {
            report.put("before_drain_stats", control(args[0], "/stats", false));
            long drain = System.nanoTime(); control(args[0], "/flush", true); control(args[0], "/compact", true);
            report.put("drain_seconds", (System.nanoTime() - drain) / 1e9);
            report.put("drained_stats", control(args[0], "/stats", false));
        }
        for (long ts : new long[]{0, keys / 4, keys / 2, keys, Long.MAX_VALUE}) for (int i = 0; i < keys; i += 32) {
            var query = probe.query(i, i + 31, ts);
            check(probe.clients[(i / 32) % 2].read(query), ts, probe.answers(query));
        }
        report.put("input_sha256", HexFormat.of().formatHex(probe.identity.digest()));
        report.put("correctness", "hand-checked history, " + keys + " immediate reads, complete keysets at five read timestamps passed");
        report.put("workload", keys + " keys in each of two encoded namespaces; " + keys + " out-of-order versioned writes; two publishers");
        Files.writeString(output, Protocol.JSON.toJson(report) + "\n");
    }
}
