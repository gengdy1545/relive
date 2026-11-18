package org.relive;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.IOException;
import java.nio.file.Files;
import java.util.UUID;

import static org.junit.Assert.*;

public class ObjectStorageTest {
    @Rule public TemporaryFolder temporary = new TemporaryFolder();

    @Test(timeout = 15000) public void uploadHasItsOwnBoundedDeadline() throws Exception {
        try (var http = new TestStores.FakeS3();
                var client = software.amazon.awssdk.services.s3.S3Client.builder()
                        .endpointOverride(java.net.URI.create(http.endpoint()))
                        .region(software.amazon.awssdk.regions.Region.US_EAST_1)
                        .credentialsProvider(software.amazon.awssdk.auth.credentials.StaticCredentialsProvider.create(
                                software.amazon.awssdk.auth.credentials.AwsBasicCredentials.create("test", "test")))
                        .serviceConfiguration(software.amazon.awssdk.services.s3.S3Configuration.builder()
                                .pathStyleAccessEnabled(true).chunkedEncodingEnabled(false).build())
                        .overrideConfiguration(c -> c.retryPolicy(software.amazon.awssdk.core.retry.RetryPolicy.none())
                                .apiCallAttemptTimeout(java.time.Duration.ofMillis(500))
                                .apiCallTimeout(java.time.Duration.ofMillis(750))).build();
                var storage = new ObjectStorage(client, "bucket", "prefix", "test-store", "s3")) {
            var source = temporary.newFile().toPath();
            byte[] bytes = {4, 5, 6};
            Files.write(source, bytes);
            String name = UUID.randomUUID() + ".sst";
            var worker = java.util.concurrent.Executors.newSingleThreadExecutor();
            http.fault.set("pause-put");
            try {
                var upload = worker.submit(() -> { storage.upload(name, source); return null; });
                assertTrue(http.uploadEntered.await(5, java.util.concurrent.TimeUnit.SECONDS));
                assertThrows(java.util.concurrent.TimeoutException.class,
                        () -> upload.get(1200, java.util.concurrent.TimeUnit.MILLISECONDS));
                http.uploadRelease.countDown();
                upload.get(3, java.util.concurrent.TimeUnit.SECONDS);
                assertArrayEquals(bytes, http.objects.get("/bucket/prefix/" + name));
                assertEquals(0, storage.io().retries());
            } finally {
                http.uploadRelease.countDown();
                worker.shutdownNow();
            }
        }
    }

    @Test public void rangeReadsPreserveObjectIdentityAndNeverOverwrite() throws Exception {
        try (var http = new TestStores.FakeS3(); var storage = new ObjectStorage(http.client(), "bucket", "prefix", "test-store", "s3")) {
            var source = temporary.newFile().toPath();
            byte[] bytes = {0, 1, 2, 3, 4, 5, 6, 7};
            Files.write(source, bytes);
            String name = UUID.randomUUID() + ".sst";
            storage.upload(name, source);
            assertEquals("test-store", storage.identity());
            try (var input = storage.open(name, bytes.length)) {
                assertEquals(bytes.length, input.size());
                assertArrayEquals(new byte[]{2, 3, 4}, input.read(3, 2).array());
                assertArrayEquals(new byte[0], input.read(0, bytes.length).array());
                assertThrows(IOException.class, () -> input.read(2, bytes.length - 1));
                assertThrows(IOException.class, () -> input.read(1, -1));
            }
            Files.write(source, new byte[]{9});
            assertThrows(IOException.class, () -> storage.upload(name, source));
            assertArrayEquals(bytes, http.objects.get("/bucket/prefix/" + name));
            assertThrows(IOException.class, () -> storage.open(name, bytes.length + 1));
            assertThrows(IOException.class, () -> storage.open("../" + name, bytes.length));
            storage.delete(name);
            var io = storage.io();
            assertEquals(java.util.Map.of("PutObject", 2L, "HeadObject", 3L, "GetObject", 1L, "DeleteObject", 1L), io.callsByOperation());
            assertEquals(7, io.calls());
            assertEquals(7, io.attempts());
            assertEquals(0, io.retries());
            assertEquals(1, io.failedCalls());
            assertEquals(3, io.rangePayloadBytes());
            assertEquals(8, io.uploadedObjectBytes());
            assertTrue(io.apiResponseNanos() > 0);
        }
    }

    @Test public void malformedRangeResponsesAndFailedUploadsAreRejected() throws Exception {
        try (var http = new TestStores.FakeS3(); var storage = new ObjectStorage(http.client(), "bucket", "prefix", "test-store", "s3")) {
            var source = temporary.newFile().toPath();
            Files.write(source, new byte[]{0, 1, 2, 3, 4, 5, 6, 7});
            String name = UUID.randomUUID() + ".sst";
            storage.upload(name, source);
            try (var input = storage.open(name, 8)) {
                for (String fault : new String[]{"bad-range", "changed-etag", "truncated", "full-get"}) {
                    http.fault.set(fault);
                    assertThrows(fault, IOException.class, () -> input.read(3, 2));
                }
            }
            http.fault.set("fail-put");
            String failed = UUID.randomUUID() + ".sst";
            assertThrows(IOException.class, () -> storage.upload(failed, source));
            assertFalse(http.objects.containsKey("/bucket/prefix/" + failed));
        }
    }

    @Test public void countersIncludeStorageRetriesWithoutCountingThemAsNewCalls() throws Exception {
        try (var http = new TestStores.FakeS3(); var storage = new ObjectStorage(
                TestStores.client(http.endpoint(), software.amazon.awssdk.core.retry.RetryPolicy.builder().numRetries(1).build()),
                "bucket", "prefix", "test-store", "s3")) {
            var source = temporary.newFile().toPath();
            byte[] bytes = new byte[9 * (1 << 20) + 17];
            for (int i = 0; i < bytes.length; i++) bytes[i] = (byte) (i ^ i >>> 9 ^ i >>> 17);
            Files.write(source, bytes);
            http.fault.set("fail-put");
            String name = UUID.randomUUID() + ".sst";
            storage.upload(name, source);
            assertArrayEquals(bytes, http.objects.get("/bucket/prefix/" + name));
            var io = storage.io();
            assertEquals(2, io.calls());
            assertEquals(3, io.attempts());
            assertEquals(1, io.retries());
            assertEquals(0, io.failedCalls());
            assertEquals(bytes.length, io.uploadedObjectBytes());
        }
    }

    @Test public void cosRejectsVersionedBucketAndForbidsOverwrite() throws Exception {
        try (var http = new TestStores.FakeS3()) {
            String identity = "opaque-store-identity";
            http.fault.set("versioned");
            assertThrows(IOException.class, () -> new ObjectStorage(http.client(), "bucket", "prefix", identity, "cos"));
            try (var storage = new ObjectStorage(http.client(), "bucket", "prefix", identity, "cos")) {
                assertEquals(identity, storage.identity());
                var source = temporary.newFile().toPath();
                Files.write(source, new byte[]{4, 5, 6});
                String name = UUID.randomUUID() + ".sst";
                storage.upload(name, source);
                assertThrows(IOException.class, () -> storage.upload(name, source));
            }
        }
    }

    @Test public void unsupportedObjectSizesFailBeforeUpload() throws Exception {
        try (var http = new TestStores.FakeS3(); var storage = new ObjectStorage(http.client(), "bucket", "prefix", "test-store", "s3")) {
            var source = temporary.newFile().toPath();
            String name = UUID.randomUUID() + ".sst";
            assertThrows(IOException.class, () -> storage.upload(name, source));
            try (var file = java.nio.channels.FileChannel.open(source, java.nio.file.StandardOpenOption.WRITE)) {
                file.write(java.nio.ByteBuffer.wrap(new byte[]{1}), 5_000_000_000L);
            }
            assertTrue(assertThrows(IOException.class, () -> storage.upload(name, source)).getMessage().contains("5,000,000,000"));
            assertTrue(http.objects.isEmpty());
        }
    }
}
