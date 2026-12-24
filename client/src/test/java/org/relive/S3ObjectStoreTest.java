package org.relive;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import software.amazon.awssdk.core.ResponseInputStream;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.util.List;
import java.util.Random;
import java.util.UUID;
import java.util.function.Consumer;

import static org.junit.Assert.*;

public class S3ObjectStoreTest {
    @Rule public TemporaryFolder temporary = new TemporaryFolder();

    private static final class Ranges implements S3Client {
        final byte[] data;
        GetObjectRequest request;
        byte[] destination;
        int extra, closed;
        boolean stopped;
        String version = "version";

        Ranges(byte[] data) { this.data = data; }
        Ranges() { this(new byte[100000]); new Random(41).nextBytes(data); }
        @Override public String serviceName() { return "s3"; }
        @Override public void close() { stopped = true; }

        @Override public ResponseInputStream<GetObjectResponse> getObject(Consumer<GetObjectRequest.Builder> configure) {
            if (stopped) throw new IllegalStateException("Read on closed S3 client");
            var builder = GetObjectRequest.builder();
            configure.accept(builder);
            request = builder.build();
            var range = request.range().substring("bytes=".length()).split("-");
            int start = Integer.parseInt(range[0]), end = Integer.parseInt(range[1]);
            var response = GetObjectResponse.builder().eTag(version)
                    .contentRange("bytes " + start + "-" + end + "/" + data.length).build();
            var body = new ByteArrayInputStream(data, start, end - start + 1 + extra) {
                @Override public int read(byte[] buffer, int offset, int length) {
                    destination = buffer;
                    return super.read(buffer, offset, Math.min(length, 997));
                }
                @Override public void close() { closed++; }
            };
            return new ResponseInputStream<>(response, body);
        }
    }

    @Test public void fragmentedResponsesFillTheReturnedBufferAndKeepTheVersion() throws Exception {
        var ranges = new Ranges();
        try (var store = new S3ObjectStore(ranges, "bucket", "prefix");
             var input = store.open("file", ranges.data.length)) {
            var tail = input.read(90000, 10000);
            assertSame(ranges.destination, tail.array());
            assertNull(ranges.request.ifMatch());
            assertEquals("bytes=10000-99999", ranges.request.range());
            var head = input.read(10000, 0);
            assertSame(ranges.destination, head.array());
            assertEquals("version", ranges.request.ifMatch());
            assertEquals("bytes=0-9999", ranges.request.range());
            byte[] joined = new byte[ranges.data.length];
            head.get(joined, 0, 10000);
            tail.get(joined, 10000, 90000);
            assertArrayEquals(ranges.data, joined);
            assertEquals(2, ranges.closed);
        }
    }

    @Test public void shortLongAndWrongSizeResponsesFailAndClose() throws Exception {
        var ranges = new Ranges();
        try (var store = new S3ObjectStore(ranges, "bucket", "");
             var input = store.open("file", ranges.data.length);
             var wrong = store.open("file", ranges.data.length - 1)) {
            assertThrows(IOException.class, () -> wrong.read(10000, 0));
            ranges.version = "";
            assertThrows(IOException.class, () -> input.read(10000, 0));
            ranges.version = "version";
            ranges.extra = -1;
            assertThrows(IOException.class, () -> input.read(10000, 0));
            ranges.extra = 1;
            assertThrows(IOException.class, () -> input.read(10000, 0));
            assertEquals(4, ranges.closed);
        }
    }

    @Test public void sharedReadsCannotChangeTheOpenersTransportOrObjectLocation() throws Exception {
        var first = new Ranges();
        var second = new Ranges(first.data);
        try (var owner = new S3ObjectStore(first, "bucket", "prefix");
             var other = new S3ObjectStore(second, "bucket", "prefix");
             var input = owner.open("file", first.data.length)) {
            assertThrows(IOException.class, () -> input.forReader(other));
            input.read(100, 0);
            assertSame(input, input.forReader(owner));
            try (var wrongBucket = new S3ObjectStore(new Ranges(), "other", "prefix");
                 var wrongPrefix = new S3ObjectStore(new Ranges(), "bucket", "other")) {
                assertThrows(IOException.class, () -> input.forReader(wrongBucket));
                assertThrows(IOException.class, () -> input.forReader(wrongPrefix));
            }
            var borrowed = input.forReader(other);
            input.read(100, 100);
            assertNull(second.request);
            borrowed.read(100, 200);
            assertEquals("bytes=100-199", first.request.range());
            assertEquals("bytes=200-299", second.request.range());
            assertEquals("version", second.request.ifMatch());
        }
    }

    @Test public void anotherReaderReusesTheDirectoryAndVersionAfterTheOpenerCloses() throws Exception {
        var root = temporary.getRoot().toPath();
        var db = new ReliveClientConfig.Database("dynamodb", "unused", "ns", null, "us-east-1",
                null, null, null, 2000, 0);
        var config = new ReliveClientConfig(root, "demo", List.of("a"), db, 12, 10);
        var meta = new MemoryMetaStore();
        ReliveClient.initialize(config, meta);
        var path = root.resolve("object");
        var rows = List.of(new SortedRun.Row("01", 1, "ab".repeat(17000)),
                new SortedRun.Row("03", 1, "cd".repeat(17000))).iterator();
        var written = SortedRun.writeFile(path, () -> rows.hasNext() ? rows.next() : null, 20000);
        var run = new Layout.Run(UUID.randomUUID(), 1, written.bytes(), 2, "01", "03", 1, 1, written.tailBytes());
        meta.land(new MetaStore.Shard("demo", "a"), new LayoutEvent.Lower(UUID.randomUUID(), UUID.randomUUID(),
                List.of(), List.of(), List.of(run), 1));
        var first = new Ranges(Files.readAllBytes(path));
        var second = new Ranges(first.data);
        try (var reader = ReliveClient.openExisting(config, meta, new S3ObjectStore(first, "bucket", ""), true)) {
            assertEquals("ab".repeat(17000), reader.readVersion("a", "01", 1).value());
        }
        assertTrue(first.stopped);
        try (var reader = ReliveClient.openExisting(config, meta, new S3ObjectStore(second, "bucket", ""), true)) {
            assertEquals("ab".repeat(17000), reader.readVersion("a", "01", 1).value());
            assertNull(second.request);
            second.version = "changed";
            assertThrows(IOException.class, () -> reader.readVersion("a", "03", 1));
            assertEquals("version", second.request.ifMatch());
            second.version = "version";
            assertEquals("cd".repeat(17000), reader.readVersion("a", "03", 1).value());
            assertEquals("version", second.request.ifMatch());
            assertEquals(2, second.closed);
        }
    }
}
