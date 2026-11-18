package org.relive;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.relive.Protocol.*;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import static org.junit.Assert.*;
import static org.relive.IndexStoreTest.*;

public class IndexServerTest {
    @Rule public TemporaryFolder temporary = new TemporaryFolder();

    @Test(timeout = 45000) public void twoProcessesObserveWritesAcrossMaintenanceAndForcedExit() throws Exception {
        var path = temporary.newFolder("shared").toPath();
        try (var first = start(path); var second = start(path)) {
            for (int i = 1; i <= 12; i++) {
                var writer = (i & 1) == 0 ? first.client : second.client;
                var reader = (i & 1) == 0 ? second.client : first.client;
                String value = String.format("%02x", i);
                // Descending arrival order must not become the version order.
                long ts = 130 - i * 10;
                writer.write(write(put("1001", ts, value), put("2001", ts, value)));
                var result = reader.read(read(ts, point("1001"), point("2001")));
                assertEquals(ts, result.ts());
                assertEquals(value, result.scans().get(0).get(0).value());
                assertEquals(value, result.scans().get(1).get(0).value());
                if (i == 4 || i == 8) maintenance(first.address, "/flush");
            }
            maintenance(second.address, "/compact");
            first.process.destroyForcibly(); assertTrue(first.process.waitFor(5, TimeUnit.SECONDS));
            try (var reopened = start(path)) {
                assertEquals("01", reopened.client.read(read(120, point("1001"))).scans().get(0).get(0).value());
                assertEquals("0c", reopened.client.read(read(10, point("1001"))).scans().get(0).get(0).value());
                reopened.client.write(write(delete("1001", 130), delete("2001", 130)));
                assertTrue(second.client.read(read(130, all())).scans().get(0).isEmpty());
                reopened.client.write(write(put("1001", 140, "ff")));
                assertEquals("ff", second.client.read(read(140, point("1001"))).scans().get(0).get(0).value());
            }
        }
    }

    @Test(timeout = 30000) public void conflictingSameVersionHasOneWinnerAndIdenticalRetryIsSafe() throws Exception {
        var path = temporary.newFolder("shared").toPath();
        var pool = Executors.newFixedThreadPool(2);
        try (var first = start(path); var second = start(path)) {
            var gate = new CountDownLatch(1);
            var a = pool.submit(() -> claim(first.client, gate, "aa"));
            var b = pool.submit(() -> claim(second.client, gate, "bb"));
            gate.countDown();
            var statuses = List.of(a.get(10, TimeUnit.SECONDS), b.get(10, TimeUnit.SECONDS));
            assertTrue(statuses.contains(200)); assertTrue(statuses.contains(409));
            var before = first.client.read(read(10, all()));
            assertEquals(1, before.scans().get(0).size());
            assertEquals(before, second.client.read(read(10, all())));
            String value = before.scans().get(0).get(0).value();
            second.client.write(write(put("01", 10, value)));
            assertEquals(before, first.client.read(read(10, all())));
        } finally { pool.shutdownNow(); }
    }

    private static int claim(TestHttpClient client, CountDownLatch gate, String value) throws Exception {
        gate.await();
        try { client.write(write(put("01", 10, value))); return 200; }
        catch (TestHttpClient.Rejected rejected) { return rejected.status(); }
    }

    @Test(timeout = 60000) public void observersDoNotQueueBehindBlockedWrites() throws Exception {
        var path = temporary.newFolder("shared").toPath();
        try (var service = start(path);
             var file = java.nio.channels.FileChannel.open(path.resolve("publish.lock"), java.nio.file.StandardOpenOption.WRITE)) {
            var http = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
            var writes = new java.util.ArrayList<java.util.concurrent.CompletableFuture<HttpResponse<String>>>();
            try (var held = file.lock()) {
                // Eight writes wait on the shared lock: four occupy every data worker, four are queued.
                for (int i = 0; i < 8; i++) writes.add(http.sendAsync(HttpRequest.newBuilder(URI.create(service.address + "/write"))
                        .POST(HttpRequest.BodyPublishers.ofString("{\"rows\":[{\"key\":\"0" + i + "\",\"ts\":10,\"value\":\"aa\"}]}")).build(),
                        HttpResponse.BodyHandlers.ofString()));
                Thread.sleep(1000);
                long started = System.nanoTime();
                var describe = http.send(HttpRequest.newBuilder(URI.create(service.address + "/describe"))
                        .timeout(Duration.ofSeconds(4)).GET().build(), HttpResponse.BodyHandlers.ofString());
                assertEquals(200, describe.statusCode());
                assertTrue("describe waited behind writes", System.nanoTime() - started < TimeUnit.SECONDS.toNanos(1));
            }
            for (var write : writes) assertTrue(List.of(200, 503).contains(write.get(30, TimeUnit.SECONDS).statusCode()));
        }
    }

    @Test(timeout = 60000) public void readsDoNotQueueBehindWritesAwaitingCommit() throws Exception {
        var path = temporary.newFolder("shared").toPath();
        try (var service = start(path);
             var file = java.nio.channels.FileChannel.open(path.resolve("publish.lock"), java.nio.file.StandardOpenOption.WRITE)) {
            var http = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
            java.util.function.Function<String, HttpRequest> post = body -> HttpRequest.newBuilder(URI.create(service.address + "/write"))
                    .POST(HttpRequest.BodyPublishers.ofString(body)).build();
            assertEquals(200, http.send(post.apply("{\"rows\":[{\"key\":\"01\",\"ts\":10,\"value\":\"aa\"}]}"), HttpResponse.BodyHandlers.ofString()).statusCode());
            var writes = new java.util.ArrayList<java.util.concurrent.CompletableFuture<HttpResponse<String>>>();
            try (var held = file.lock()) {
                for (int i = 0; i < 256; i++) writes.add(http.sendAsync(post.apply("{\"rows\":[{\"key\":\"" + String.format("%04x", i + 2) + "\",\"ts\":10,\"value\":\"aa\"}]}"), HttpResponse.BodyHandlers.ofString()));
                Thread.sleep(1000);
                long started = System.nanoTime();
                assertEquals(List.of(new Entry("01", 10, "aa")), service.client.read(read(20, point("01"))).scans().get(0));
                assertTrue("read queued behind writes", System.nanoTime() - started < TimeUnit.SECONDS.toNanos(2));
            }
            for (var write : writes) {
                var response = write.get(30, TimeUnit.SECONDS);
                assertEquals(response.body(), 200, response.statusCode());
            }
            var conflict = http.send(post.apply("{\"rows\":[{\"key\":\"01\",\"ts\":10,\"value\":\"bb\"}]}"), HttpResponse.BodyHandlers.ofString());
            assertEquals(conflict.body(), 409, conflict.statusCode());
        }
    }

    @Test(timeout = 30000) public void malformedAndObsoleteRequestsNeverWriteAnything() throws Exception {
        try (var service = start(temporary.newFolder("shared").toPath())) {
            var http = HttpClient.newHttpClient();
            for (String body : List.of(
                    "{\"rows\":[{\"key\":\"01\",\"ts\":10,\"value\":\"aa\"},{\"key\":\"02\",\"ts\":10}]}",
                    "null", "{}", "{broken", "{\"rows\":[null]}",
                    "{\"rows\":[{\"key\":\"01\",\"value\":\"aa\"}]}",
                    "{\"rows\":[{\"key\":\"01\",\"ts\":\"10\",\"value\":\"aa\"}]}",
                    "{\"rows\":[{\"key\":\"01\",\"ts\":1.5,\"value\":\"aa\"}]}",
                    "{\"rows\":[{\"key\":\"01\",\"ts\":9223372036854775808,\"value\":\"aa\"}]}",
                    "{\"rows\":[{\"index\":\"pk\",\"key\":\"01\",\"ts\":0,\"value\":null}]}",
                    "{\"parent\":\"\",\"id\":\"a\",\"changes\":[]}")) {
                var request = HttpRequest.newBuilder(URI.create(service.address + "/write"))
                        .timeout(Duration.ofSeconds(5)).POST(HttpRequest.BodyPublishers.ofString(body)).build();
                var response = http.send(request, HttpResponse.BodyHandlers.ofString());
                assertEquals(response.body(), 400, response.statusCode());
                assertTrue(service.client.read(read(10, all())).scans().get(0).isEmpty());
            }
            for (String path : List.of("/commit", "/stage", "/publish", "/head", "/read")) {
                var response = http.send(HttpRequest.newBuilder(URI.create(service.address + path))
                        .POST(HttpRequest.BodyPublishers.ofString("{}")).build(), HttpResponse.BodyHandlers.ofString());
                assertEquals(404, response.statusCode());
            }
            service.client.write(write(put("01", 10, "aa")));
            assertEquals("aa", service.client.read(read(10, all())).scans().get(0).get(0).value());
        }
    }

    @Test(timeout = 60000) public void streamingReturnsMoreThanTenThousandRowsAndEightMiB() throws Exception {
        try (var server = TestStores.server(temporary.newFolder().toPath(), 0)) {
            var client = new TestHttpClient(URI.create(server.address()));
            for (int batch = 0; batch < 2; batch++) {
                var rows = new java.util.ArrayList<Mutation>();
                for (int i = batch * 6000; i < (batch + 1) * 6000; i++) rows.add(put(String.format("%08x", i), 0, "aa".repeat(400)));
                client.write(new Write(rows));
            }
            var body = post(server.address(), "/stream", read(0, all()));
            assertTrue(body.length() > Protocol.MAX_BYTES);
            assertTrue(body.endsWith("\n"));
            var lines = body.lines().toList(); assertEquals(12002, lines.size());
            for (int i = 0; i < 12000; i++) {
                var frame = com.google.gson.JsonParser.parseString(lines.get(i + 1)).getAsJsonObject();
                assertEquals(String.format("%08x", i), frame.getAsJsonObject("entry").get("key").getAsString());
                assertEquals(0, frame.getAsJsonObject("entry").get("ts").getAsLong());
            }
            var done = com.google.gson.JsonParser.parseString(lines.get(12001)).getAsJsonObject();
            assertTrue(done.get("done").getAsBoolean()); assertEquals(12000, done.getAsJsonArray("counts").get(0).getAsLong());
            assertEquals(1, client.read(read(0, point("00000001"))).scans().get(0).size());
        }
    }

    @Test public void probeReaderRequiresCompleteOrderedFramesAndExactCounts() throws Exception {
        var request = read(10, all(), all());
        String header = "{\"ts\":10,\"scans\":2}\n";
        String first = "{\"scan\":0,\"entry\":{\"key\":\"01\",\"ts\":0,\"value\":\"\"}}\n";
        String second = first.replace("\"scan\":0", "\"scan\":1");
        String end = "{\"done\":true,\"counts\":[1,1]}\n";
        var row = new Entry("01", 0, "");
        assertEquals(List.of(List.of(row), List.of(row)), TestHttpClient.collect(request, header + first + second + end).scans());
        for (String suffix : List.of(first + second, second + first + end, first + end, first + second + end.stripTrailing(),
                first + second + end + first, first + second + end.replace("[1,1]", "[1,\"1\"]")))
            assertThrows(IOException.class, () -> TestHttpClient.collect(request, header + suffix));
    }

    private static void maintenance(String address, String path) throws Exception {
        var request = HttpRequest.newBuilder(URI.create(address + path)).timeout(Duration.ofSeconds(10))
                .POST(HttpRequest.BodyPublishers.noBody()).build();
        var response = HttpClient.newHttpClient().send(request, HttpResponse.BodyHandlers.ofString());
        assertEquals(response.body(), 200, response.statusCode());
    }
    private static String post(String address, String path, Object body) throws Exception {
        var request = HttpRequest.newBuilder(URI.create(address + path)).timeout(Duration.ofSeconds(30))
                .POST(HttpRequest.BodyPublishers.ofString(Protocol.JSON.toJson(body))).build();
        var response = HttpClient.newHttpClient().send(request, HttpResponse.BodyHandlers.ofString());
        assertEquals(response.body(), 200, response.statusCode());
        return response.body();
    }

    private Running start(Path directory) throws Exception {
        Path output = temporary.newFile().toPath();
        String classpath = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
        Process process = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-Xmx256m", "-cp", classpath, TestServer.class.getName(), directory.toString(), TestStores.endpoint())
                .redirectErrorStream(true).redirectOutput(output.toFile()).start();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (process.isAlive() && System.nanoTime() < deadline) {
            for (String line : Files.readAllLines(output)) {
                if (line.startsWith("LISTENING ")) return new Running(process, line.substring(10));
            }
            Thread.sleep(10);
        }
        process.destroyForcibly();
        process.waitFor(5, TimeUnit.SECONDS);
        throw new IOException("Service failed to start: " + Files.readString(output));
    }

    private static final class Running implements AutoCloseable {
        final Process process;
        final String address;
        final TestHttpClient client;
        Running(Process process, String address) {
            this.process = process;
            this.address = address;
            client = new TestHttpClient(URI.create(address));
        }
        @Override public void close() throws Exception {
            process.destroy();
            if (!process.waitFor(3, TimeUnit.SECONDS)) {
                process.destroyForcibly();
                assertTrue("Service did not terminate", process.waitFor(3, TimeUnit.SECONDS));
            }
        }
    }
}
