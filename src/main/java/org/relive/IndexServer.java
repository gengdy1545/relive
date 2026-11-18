package org.relive;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.io.BufferedOutputStream;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/** Loopback HTTP service backed exclusively by shared NFS and object storage. */
public final class IndexServer implements AutoCloseable {
    private final IndexStore store;
    private final HttpServer server;
    private static final int WORKERS = StorageConfig.HTTP_WORKERS;
    private final ThreadPoolExecutor workers = new ThreadPoolExecutor(WORKERS, WORKERS, 0, TimeUnit.SECONDS,
            new ArrayBlockingQueue<>(4096));
    /** Accepts exchanges and serves /stats and /describe, so observers never queue behind data requests. */
    private final ThreadPoolExecutor control = new ThreadPoolExecutor(2, 2, 0, TimeUnit.SECONDS,
            new ArrayBlockingQueue<>(4096));
    /** Sends write responses when their group commit completes, so a write does not park a data worker. */
    private final java.util.concurrent.ExecutorService replies = java.util.concurrent.Executors.newFixedThreadPool(2, task -> {
        var thread = new Thread(task, "relive-http-reply");
        thread.setDaemon(true);
        return thread;
    });
    private static final java.util.Set<String> DATA = java.util.Set.of("/write", "/stream", "/bind", "/flush", "/compact");

    public IndexServer(StorageConfig config, int port) throws IOException {
        this(new IndexStore(config), port);
    }

    IndexServer(IndexStore store, int port) throws IOException {
        this.store = store;
        try {
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", port), 64);
            server.setExecutor(control);
            server.createContext("/", this::dispatch);
            server.start();
        } catch (IOException | RuntimeException error) {
            store.close();
            workers.shutdownNow();
            control.shutdownNow();
            replies.shutdownNow();
            throw error;
        }
    }

    public String address() { return "http://127.0.0.1:" + server.getAddress().getPort(); }

    private void dispatch(HttpExchange exchange) throws IOException {
        if (!DATA.contains(exchange.getRequestURI().getPath())) {
            handle(exchange);
            return;
        }
        try {
            workers.execute(() -> {
                try { handle(exchange); }
                catch (IOException disconnected) { /* handle closed the exchange; the client sees the failure */ }
            });
        } catch (java.util.concurrent.RejectedExecutionException busy) {
            try (exchange) { respond(exchange, 503, new Protocol.Error("Too many concurrent requests")); }
        }
    }

    private void handle(HttpExchange exchange) throws IOException {
        java.util.concurrent.CompletableFuture<Protocol.Ack> deferred = null;
        try {
            Object result;
            int status = 200;
            try {
                String path = exchange.getRequestURI().getPath();
                String method = exchange.getRequestMethod();
                if (path.equals("/stats") || path.equals("/describe")) {
                    if (!method.equals("GET")) {
                        respond(exchange, 405, new Protocol.Error("Use GET"));
                        return;
                    }
                    result = switch (path) {
                        case "/stats" -> store.stats();
                        default -> java.util.Map.of("name", "relive", "transactionLocalReads", false,
                                "streamingReads", true, "searchGroups", false, "versionedKeys", true,
                                "durability", "shared_nfs_fsync", "levelOneStorage", "object_storage", "maxWriteRows", 10000,
                                "location", store.storageLocation(), "readConcurrency", WORKERS);
                    };
                } else if (path.equals("/flush") || path.equals("/compact")) {
                    if (!method.equals("POST")) {
                        respond(exchange, 405, new Protocol.Error("Use POST"));
                        return;
                    }
                    result = path.equals("/flush") ? store.flush() : store.compact();
                } else if (java.util.List.of("/write", "/stream", "/bind").contains(path)) {
                    if (!method.equals("POST")) {
                        respond(exchange, 405, new Protocol.Error("Use POST"));
                        return;
                    }
                    byte[] bytes = exchange.getRequestBody().readNBytes(Protocol.MAX_BYTES + 1);
                    if (bytes.length > Protocol.MAX_BYTES) {
                        respond(exchange, 413, new Protocol.Error("Request exceeds 8 MiB"));
                        return;
                    }
                    String json = StandardCharsets.UTF_8.newDecoder()
                            .onMalformedInput(CodingErrorAction.REPORT).decode(ByteBuffer.wrap(bytes)).toString();
                    if (path.equals("/stream")) {
                        stream(exchange, Protocol.decode(json, Protocol.Read.class));
                        return;
                    }
                    if (path.equals("/write")) {
                        deferred = store.writeAsync(Protocol.decode(json, Protocol.Write.class));
                        return;
                    }
                    result = store.bind(Protocol.decode(json, Protocol.Binding.class));
                } else {
                    respond(exchange, 404, new Protocol.Error("Unknown endpoint"));
                    return;
                }
            } catch (IndexStore.Conflict conflict) {
                status = 409;
                result = new Protocol.Error(conflict.getMessage());
            } catch (IllegalArgumentException
                     | java.nio.charset.CharacterCodingException invalid) {
                status = 400;
                result = new Protocol.Error("Invalid request: " + invalid.getMessage());
            } catch (IOException unavailable) {
                status = 503;
                result = new Protocol.Error("Storage unavailable; write outcome may be unknown: " + unavailable.getMessage());
            }
            respond(exchange, status, result);
        } finally {
            if (deferred == null) exchange.close();
            else deferred.whenCompleteAsync((ack, error) -> reply(exchange, ack, error), replies);
        }
    }

    /** Same statuses as synchronous requests: 409 conflict, 400 invalid, 503 unknown outcome. */
    private static void reply(HttpExchange exchange, Protocol.Ack ack, Throwable error) {
        try (exchange) {
            Throwable cause = error instanceof java.util.concurrent.CompletionException && error.getCause() != null ? error.getCause() : error;
            if (cause == null) respond(exchange, 200, ack);
            else if (cause instanceof IndexStore.Conflict conflict) respond(exchange, 409, new Protocol.Error(conflict.getMessage()));
            else if (cause instanceof IllegalArgumentException invalid) respond(exchange, 400, new Protocol.Error("Invalid request: " + invalid.getMessage()));
            else respond(exchange, 503, new Protocol.Error("Storage unavailable; write outcome may be unknown: " + cause.getMessage()));
        } catch (IOException disconnected) {
            // The client sees a missing response; the write outcome stays unknown to it.
        }
    }

    private void stream(HttpExchange exchange, Protocol.Read request) throws IOException {
        boolean[] started = {false};
        long[][] counts = {null};
        var output = new BufferedOutputStream(exchange.getResponseBody(), 65536);
        java.util.function.Consumer<Object> line = value -> {
            try {
                output.write(Protocol.JSON.toJson(value).getBytes(StandardCharsets.UTF_8));
                output.write('\n');
            } catch (IOException error) { throw new UncheckedIOException(error); }
        };
        try {
            store.stream(request, new IndexStore.ReadSink() {
                public void begin(long ts, int scans) {
                    try {
                        exchange.getResponseHeaders().set("Content-Type", "application/x-ndjson; charset=utf-8");
                        exchange.sendResponseHeaders(200, 0);
                        started[0] = true;
                        counts[0] = new long[scans];
                        line.accept(java.util.Map.of("ts", ts, "scans", scans));
                    } catch (IOException error) { throw new UncheckedIOException(error); }
                }
                public void entry(int scan, Protocol.Entry entry) {
                    line.accept(java.util.Map.of("scan", scan, "entry", entry));
                    counts[0][scan]++;
                }
            });
            line.accept(java.util.Map.of("done", true, "counts", counts[0]));
            output.flush();
        } catch (UncheckedIOException disconnected) {
            // The missing terminal frame makes a disconnected query fail at the client.
        } catch (IOException | RuntimeException error) {
            if (!started[0]) throw error;
            // Do not turn partial output into a successful, truncated result.
            System.err.println("Relive stream failed before completion: " + error);
        }
    }

    private static void respond(HttpExchange exchange, int status, Object result) throws IOException {
        byte[] bytes = Protocol.JSON.toJson(result).getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
        exchange.sendResponseHeaders(status, bytes.length);
        exchange.getResponseBody().write(bytes);
    }

    @Override
    public void close() throws IOException {
        server.stop(0);
        workers.shutdownNow();
        control.shutdownNow();
        store.close();
        replies.shutdown();
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 2) throw new IllegalArgumentException("Usage: java -jar relive.jar CONFIG.json PORT");
        var service = new IndexServer(StorageConfig.load(Path.of(args[0])), Integer.parseInt(args[1]));
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            try {
                service.close();
            } catch (IOException error) {
                System.err.println("Relive shutdown failed: " + error.getMessage());
            }
        }));
        System.out.println("LISTENING " + service.address());
    }
}
