package org.relive;

import com.sun.net.httpserver.HttpServer;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.*;

/** Opens the configured S3 adapter against a local HTTP range server, without injecting an ObjectStore. */
public class ConfiguredStorageTest {
    @Rule public TemporaryFolder temporary = new TemporaryFolder();

    @Test public void writersAndReadersOpenConfiguredLevelOneStorage() throws Exception {
        var path = temporary.getRoot().toPath().resolve("fixture.sst");
        var rows = List.of(new SortedRun.Row("01", 7, "bb"), new SortedRun.Row("01", 3, "aa"),
                new SortedRun.Row("02", 5, null), new SortedRun.Row("02", 2, "cc")).iterator();
        SortedRun.writeFile(path, () -> rows.hasNext() ? rows.next() : null, 2);
        byte[] bytes = Files.readAllBytes(path);
        var requests = new AtomicInteger();
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/bucket/", exchange -> {
            try (exchange) {
                String range = exchange.getRequestHeaders().getFirst("Range");
                if (!exchange.getRequestMethod().equals("GET") || range == null) {
                    exchange.sendResponseHeaders(400, -1);
                    return;
                }
                String[] bounds = range.substring("bytes=".length()).split("-");
                int first = Integer.parseInt(bounds[0]), last = Integer.parseInt(bounds[1]);
                exchange.getResponseHeaders().set("ETag", "\"fixture\"");
                exchange.getResponseHeaders().set("Content-Range", "bytes " + first + "-" + last + "/" + bytes.length);
                exchange.sendResponseHeaders(206, last - first + 1);
                exchange.getResponseBody().write(bytes, first, last - first + 1);
                requests.incrementAndGet();
            }
        });
        server.start();
        try {
            for (boolean readOnly : List.of(false, true)) {
                var store = new MemoryMetaStore();
                String index = readOnly ? "reader" : "writer";
                var database = new ReliveClientConfig.Database("dynamodb", "unused", "ns", null, "us-east-1",
                        null, null, null, 2000, 0);
                var objects = new ReliveClientConfig.ObjectStorage(
                        URI.create("http://127.0.0.1:" + server.getAddress().getPort()), "us-east-1", "bucket", "",
                        true, "RELIVE_TEST_ACCESS_KEY", "RELIVE_TEST_SECRET_KEY", null);
                var config = new ReliveClientConfig(temporary.getRoot().toPath(), index, List.of("a"), database,
                        12, 500, SegmentFormat.MAX_PAYLOAD_BYTES, 1 << 20, ReliveClientConfig.DEFAULT_SEGMENT_ROWS,
                        30_000, 64 << 20, 256 * 1024, objects, ReliveClientConfig.Maintenance.DEFAULTS);
                ReliveClient.initialize(config, store);
                var shard = new MetaStore.Shard(index, "a");
                var run = new Layout.Run(UUID.randomUUID(), 1, bytes.length, 4, "01", "02", 2, 7);
                store.land(shard, new LayoutEvent.Lower(UUID.randomUUID(), UUID.randomUUID(), List.of(), List.of(),
                        List.of(run), 1));
                int before = requests.get();
                try (var client = ReliveClient.openExisting(config, store, readOnly)) {
                    assertEquals(List.of(new Protocol.Entry("01", 3, "aa"), new Protocol.Entry("02", 2, "cc")), read(client, 3));
                    assertEquals(List.of(new Protocol.Entry("01", 7, "bb")), read(client, 9));
                    assertTrue("reads must reach configured object storage", requests.get() > before);
                    if (readOnly) {
                        assertThrows(IOException.class, () -> client.write("a", new Protocol.Write(
                                List.of(new Protocol.Mutation("03", 8, "dd")))));
                        assertEquals("readers publish no segments", 1, store.generation(shard));
                    }
                }
            }
        } finally {
            server.stop(0);
        }
    }

    private static List<Protocol.Entry> read(ReliveClient client, long ts) throws IOException {
        var result = new ArrayList<Protocol.Entry>();
        client.stream("a", new Protocol.Read(ts, List.of(new Protocol.Scan(null, false, null, false, false, 0))),
                new ReliveClient.ReadSink() {
                    @Override public void begin(long timestamp, int scans) {}
                    @Override public void entry(int scan, Protocol.Entry entry) { result.add(entry); }
                });
        return result;
    }
}
