package org.relive;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.retry.RetryPolicy;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3Configuration;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.file.Path;
import java.nio.channels.FileChannel;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.relive.Protocol.*;
import java.util.HexFormat;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicReference;

/** Local files stand in for CFS only inside tests; L1 always crosses the HTTP object boundary. */
final class TestStores {
    private TestStores() {}

    private static final class Shared {
        static final FakeS3 OBJECTS = startObjects();
    }

    private static FakeS3 startObjects() {
        var ready = new CompletableFuture<FakeS3>();
        var thread = new Thread(() -> {
            try { ready.complete(new FakeS3()); }
            catch (IOException error) { ready.completeExceptionally(error); }
        }, "test-object-server-start");
        thread.setDaemon(true);
        thread.start();
        return ready.join();
    }

    static String endpoint() { return Shared.OBJECTS.endpoint(); }
    static String prefix(Path directory) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(
                    directory.toAbsolutePath().normalize().toString().getBytes(java.nio.charset.StandardCharsets.UTF_8))) + "/";
        } catch (java.security.NoSuchAlgorithmException impossible) { throw new AssertionError(impossible); }
    }

    static Layout layout(Path directory) throws IOException {
        try (var metadata = new Metadata(directory)) { return metadata.layout(); }
    }

    static void forceDirectory(Path directory) throws IOException {
        try (var channel = FileChannel.open(directory, java.nio.file.StandardOpenOption.READ)) { channel.force(true); }
    }

    record Results(long ts, List<List<Entry>> scans) {}

    static Results collect(IndexStore store, Read request) throws IOException {
        var scans = new ArrayList<List<Entry>>();
        store.stream(request, new IndexStore.ReadSink() {
            public void begin(long ts, int count) {
                for (int i = 0; i < count; i++) scans.add(new ArrayList<>());
            }
            public void entry(int scan, Entry entry) { scans.get(scan).add(entry); }
        });
        return new Results(request.ts(), scans);
    }

    static Ack writeAndWait(IndexStore store, Write write) throws IOException {
        try {
            return store.writeAsync(write).get();
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted waiting for a write; its outcome is unknown", interrupted);
        } catch (ExecutionException failure) {
            if (failure.getCause() instanceof IOException io) throw io;
            if (failure.getCause() instanceof RuntimeException runtime) throw runtime;
            throw new IOException(failure.getCause());
        }
    }

    static IndexStore open(Path directory) throws IOException { return open(directory, 4L << 20); }
    static IndexStore open(Path directory, long memoryLimit) throws IOException {
        return open(directory, memoryLimit, endpoint());
    }
    static IndexStore open(Path directory, long memoryLimit, String endpoint) throws IOException {
        var objects = new ObjectStorage(client(endpoint), "relive-tests", prefix(directory), endpoint + "/relive-tests/" + prefix(directory), "s3");
        return new IndexStore(directory, memoryLimit, objects);
    }

    static IndexServer server(Path directory, int port) throws IOException {
        return new IndexServer(open(directory), port);
    }

    static long objectBytes(Path directory, String name) {
        byte[] bytes = Shared.OBJECTS.objects.get("/relive-tests/" + prefix(directory) + name);
        if (bytes == null) throw new AssertionError("Missing L1 object " + name);
        return bytes.length;
    }

    static void failNextUpload() { Shared.OBJECTS.fault.set("fail-put"); }

    static S3Client client(String endpoint) {
        return client(endpoint, RetryPolicy.none());
    }

    static S3Client client(String endpoint, RetryPolicy retries) {
        return S3Client.builder().endpointOverride(URI.create(endpoint)).region(Region.US_EAST_1)
                .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create("test", "test")))
                .serviceConfiguration(S3Configuration.builder().pathStyleAccessEnabled(true).chunkedEncodingEnabled(false).build())
                .overrideConfiguration(builder -> builder.retryPolicy(retries))
                .build();
    }

    /** A wire-level object service, including conditional reads and immutable-object publication. */
    static final class FakeS3 implements AutoCloseable {
        final ConcurrentHashMap<String, byte[]> objects = new ConcurrentHashMap<>();
        final AtomicReference<String> fault = new AtomicReference<>();
        final java.util.concurrent.CountDownLatch uploadEntered = new java.util.concurrent.CountDownLatch(1);
        final java.util.concurrent.CountDownLatch uploadRelease = new java.util.concurrent.CountDownLatch(1);
        final java.util.concurrent.CountDownLatch readEntered = new java.util.concurrent.CountDownLatch(1);
        final java.util.concurrent.CountDownLatch readRelease = new java.util.concurrent.CountDownLatch(1);
        private final HttpServer server;
        private final java.util.concurrent.ExecutorService workers = Executors.newCachedThreadPool(task -> {
            var thread = new Thread(task, "test-object-server");
            thread.setDaemon(true);
            return thread;
        });

        FakeS3() throws IOException {
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.setExecutor(workers);
            server.createContext("/", this::handle);
            server.start();
        }
        String endpoint() { return "http://127.0.0.1:" + server.getAddress().getPort(); }
        S3Client client() { return TestStores.client(endpoint()); }

        private void handle(HttpExchange exchange) throws IOException {
            try (exchange) {
                String key = exchange.getRequestURI().getPath();
                String method = exchange.getRequestMethod();
                exchange.getResponseHeaders().set("Connection", "close");
                String failure = method.equals("GET") || method.equals("PUT") ? fault.getAndSet(null) : null;
                if (method.equals("GET") && "versioning".equals(exchange.getRequestURI().getQuery())) {
                    byte[] body = ("<VersioningConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
                            + ("versioned".equals(failure) ? "<Status>Enabled</Status>" : "")
                            + "</VersioningConfiguration>").getBytes(java.nio.charset.StandardCharsets.UTF_8);
                    exchange.getResponseHeaders().set("Content-Type", "application/xml");
                    exchange.sendResponseHeaders(200, body.length);
                    exchange.getResponseBody().write(body);
                    return;
                }
                if (method.equals("PUT")) {
                    byte[] bytes = exchange.getRequestBody().readAllBytes();
                    if ("pause-put".equals(failure)) {
                        uploadEntered.countDown();
                        try {
                            if (!uploadRelease.await(10, java.util.concurrent.TimeUnit.SECONDS))
                                throw new IOException("Test upload gate timed out");
                        } catch (InterruptedException interrupted) {
                            Thread.currentThread().interrupt();
                            throw new IOException("Test upload gate interrupted", interrupted);
                        }
                    }
                    if ("fail-put".equals(failure)) { error(exchange, 503); return; }
                    try {
                        String md5 = java.util.Base64.getEncoder().encodeToString(MessageDigest.getInstance("MD5").digest(bytes));
                        if (!md5.equals(exchange.getRequestHeaders().getFirst("Content-MD5"))) { error(exchange, 400); return; }
                    } catch (java.security.NoSuchAlgorithmException impossible) { throw new AssertionError(impossible); }
                    boolean immutable = "*".equals(exchange.getRequestHeaders().getFirst("If-None-Match"))
                            || "true".equals(exchange.getRequestHeaders().getFirst("x-cos-forbid-overwrite"));
                    if (immutable && objects.putIfAbsent(key, bytes) != null) { error(exchange, 412); return; }
                    if (!immutable) objects.put(key, bytes);
                    exchange.getResponseHeaders().set("ETag", etag(bytes));
                    exchange.sendResponseHeaders(200, -1);
                    return;
                }
                if (method.equals("DELETE")) {
                    objects.remove(key);
                    exchange.sendResponseHeaders(204, -1);
                    return;
                }
                byte[] bytes = objects.get(key);
                if (bytes == null) { error(exchange, 404); return; }
                String etag = etag(bytes);
                exchange.getResponseHeaders().set("ETag", "changed-etag".equals(failure) ? "\"changed\"" : etag);
                if (method.equals("HEAD")) {
                    exchange.getResponseHeaders().set("Content-Length", Integer.toString(bytes.length));
                    exchange.sendResponseHeaders(200, -1);
                    return;
                }
                if (!method.equals("GET")) { error(exchange, 405); return; }
                if ("pause-get".equals(failure)) {
                    readEntered.countDown();
                    try {
                        if (!readRelease.await(10, java.util.concurrent.TimeUnit.SECONDS))
                            throw new IOException("Test read gate timed out");
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        throw new IOException("Test read gate interrupted", interrupted);
                    }
                }
                String expected = exchange.getRequestHeaders().getFirst("If-Match");
                if (expected != null && !expected.equals(etag)) { error(exchange, 412); return; }
                String range = exchange.getRequestHeaders().getFirst("Range");
                if (range == null || "full-get".equals(failure)) {
                    exchange.sendResponseHeaders(200, bytes.length);
                    exchange.getResponseBody().write(bytes);
                    return;
                }
                String[] limits = range.substring("bytes=".length()).split("-", 2);
                int start = Integer.parseInt(limits[0]), end = Integer.parseInt(limits[1]);
                if (start < 0 || end < start || end >= bytes.length) { error(exchange, 416); return; }
                byte[] body = Arrays.copyOfRange(bytes, start, end + 1);
                exchange.getResponseHeaders().set("Content-Range", "bad-range".equals(failure)
                        ? "bytes 0-0/1" : "bytes " + start + "-" + end + "/" + bytes.length);
                exchange.sendResponseHeaders(206, body.length);
                exchange.getResponseBody().write(body, 0, body.length - ("truncated".equals(failure) ? 1 : 0));
            }
        }

        private static String etag(byte[] bytes) {
            try { return "\"" + HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes)) + "\""; }
            catch (java.security.NoSuchAlgorithmException impossible) { throw new AssertionError(impossible); }
        }
        private static void error(HttpExchange exchange, int status) throws IOException {
            exchange.sendResponseHeaders(status, -1);
        }
        @Override public void close() { server.stop(0); workers.shutdownNow(); }
    }
}
