package org.relive;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;

/** Explicit finite batch/load and fixed-snapshot diagnostic; does not interpret or replace a Trace. */
public final class LookupProbe {
    private static String key(int i) { return String.format("000c%08x", i); }
    private static String value(int i, long ts) { return String.format("%08x%08x", i, ts).repeat(8); }

    static List<Protocol.Entry> expected(int start, int end, long readTs) {
        var result = new ArrayList<Protocol.Entry>();
        for (int i = start; i < end; i++) {
            long ts = readTs < 10 ? 0 : 10;
            if (readTs >= 20 && i % 7 == 0) {
                if (readTs < 30 || i % 14 != 0) continue;
                ts = 30;
            }
            result.add(new Protocol.Entry(key(i), ts, value(i, ts)));
        }
        return result;
    }

    private static com.google.gson.JsonObject control(HttpClient http, String url, String path, Object body) throws Exception {
        var request = HttpRequest.newBuilder(URI.create(url + path)).timeout(Duration.ofSeconds(60));
        if (!path.equals("/stats")) request.header("Content-Type", "application/json")
                .POST(body == null ? HttpRequest.BodyPublishers.noBody() : HttpRequest.BodyPublishers.ofString(Protocol.JSON.toJson(body)));
        var response = http.send(request.build(), HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() != 200) throw new AssertionError(path + " returned " + response.statusCode() + ": " + response.body());
        return com.google.gson.JsonParser.parseString(response.body()).getAsJsonObject();
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 3 && args.length != 4) throw new IllegalArgumentException("HTTP_URL KEYS FRESH_REPORT [READ_CLIENTS]");
        int keys = Integer.parseInt(args[1]);
        if (keys != 256 && keys != 2048) throw new IllegalArgumentException("Diagnostic supports 256 or 2048 keys");
        int clients = args.length == 4 ? Integer.parseInt(args[3]) : 1;
        if (clients != 1 && clients != 3) throw new IllegalArgumentException("Diagnostic supports 1 or 3 read clients");
        Path output = Path.of(args[2]);
        if (Files.exists(output)) throw new IllegalArgumentException("Report already exists");
        var http = HttpClient.newHttpClient();
        var reader = new TestHttpClient(URI.create(args[0]), http, Duration.ofSeconds(60));
        var report = new LinkedHashMap<String, Object>();
        var phases = new ArrayList<Object>();
        var queries = new ArrayList<Object>();
        report.put("status", "failed");
        report.put("keys", keys);
        report.put("read_clients", clients);
        report.put("scope", "Finite HTTP engine diagnostic; fresh state, fixed source versions, exact key/ts/value oracle. No Trace replay or SQL speedup.");
        report.put("phases", phases);
        report.put("queries", queries);
        var workers = java.util.concurrent.Executors.newFixedThreadPool(clients);
        try {
            var empty = control(http, args[0], "/stats", null);
            if (empty.get("logicalMutationBytes").getAsLong() != 0 || empty.get("runCount").getAsInt() != 0)
                throw new IllegalArgumentException("Fresh empty store required");
            for (long ts : new long[]{0, 30, 20, 10}) {
                var phase = new LinkedHashMap<String, Object>();
                phases.add(phase);
                phase.put("source_ts", ts);
                phase.put("before", control(http, args[0], "/stats", null));
                var rows = new ArrayList<Protocol.Mutation>();
                for (int i = 0; i < keys; i++) {
                    if (ts == 20 && i % 7 != 0 || ts == 30 && i % 14 != 0) continue;
                    rows.add(new Protocol.Mutation(key(i), ts, ts == 20 ? null : value(i, ts)));
                }
                phase.put("mutations", rows.size());
                long started = System.nanoTime();
                if (ts == 0) {
                    for (int from = 0; from < keys; from += keys / 2) {
                        var write = new Protocol.Write(List.copyOf(rows.subList(from, from + keys / 2)));
                        if (control(http, args[0], "/write", write).get("rows").getAsInt() != write.rows().size()) throw new AssertionError("Wrong ACK");
                        control(http, args[0], "/flush", null);
                    }
                    control(http, args[0], "/compact", null);
                } else if (control(http, args[0], "/write", new Protocol.Write(rows)).get("rows").getAsInt() != rows.size()) throw new AssertionError("Wrong ACK");
                phase.put("seconds", (System.nanoTime() - started) / 1e9);
                phase.put("after", control(http, args[0], "/stats", null));
            }
            long started = System.nanoTime();
            control(http, args[0], "/flush", null);
            var consolidated = control(http, args[0], "/compact", null);
            report.put("forced_maintenance_seconds", (System.nanoTime() - started) / 1e9);
            report.put("after_forced_maintenance", consolidated);
            report.put("maintenance_scope", "Explicit flush and full compaction RPCs; not a normal background-idle barrier");
            if (consolidated.get("memoryCharge").getAsLong() != 0 || consolidated.get("frozenMemtables").getAsInt() != 0
                    || consolidated.get("runCount").getAsInt() != 1) throw new AssertionError("Diagnostic did not consolidate to one L1 file");
            report.put("query_mountstats_before", Files.readString(Path.of("/proc/self/mountstats")));
            for (long ts : new long[]{0, 15, 25, 35}) {
                for (int width : new int[]{1, Math.max(1, keys / 100), keys / 10, keys}) {
                    var group = new LinkedHashMap<String, Object>();
                    queries.add(group);
                    group.put("read_ts", ts);
                    group.put("key_range_width", width);
                    group.put("range_fraction", (double) width / keys);
                    group.put("kind", width == 1 ? "point" : "range");
                    group.put("before", control(http, args[0], "/stats", null));
                    var samples = new ArrayList<Object>();
                    group.put("samples", samples);
                    var calls = new ArrayList<java.util.concurrent.Callable<Object>>();
                    for (int repeat = 0; repeat < 3; repeat++) {
                        int start = repeat * 37 % (keys - width + 1), end = start + width;
                        var scan = width == 1 ? new Protocol.Scan(key(start), true, key(start), true, false, 1)
                                : new Protocol.Scan(key(start), true, key(end), false, false, 0);
                        var expected = expected(start, end, ts);
                        calls.add(() -> {
                            long sent = System.nanoTime();
                            var actual = reader.read(new Protocol.Read(ts, List.of(scan)));
                            double millis = (System.nanoTime() - sent) / 1e6;
                            PublicationProbe.check(actual, ts, List.of(expected));
                            return java.util.Map.of("milliseconds", millis, "returned_rows", expected.size(), "start", start);
                        });
                    }
                    started = System.nanoTime();
                    for (var answer : workers.invokeAll(calls)) samples.add(answer.get());
                    group.put("wall_seconds", (System.nanoTime() - started) / 1e9);
                    group.put("after", control(http, args[0], "/stats", null));
                }
            }
            report.put("query_mountstats_after", Files.readString(Path.of("/proc/self/mountstats")));
            report.put("status", "passed");
        } catch (Throwable failure) {
            report.put("first_error", failure.toString());
            throw failure;
        } finally {
            workers.shutdownNow();
            Files.writeString(output, new com.google.gson.GsonBuilder().setPrettyPrinting().create().toJson(report) + "\n",
                    StandardOpenOption.CREATE_NEW);
        }
    }
}
