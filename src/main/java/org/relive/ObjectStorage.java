package org.relive;

import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsSessionCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.core.metrics.CoreMetric;
import software.amazon.awssdk.http.ContentStreamProvider;
import software.amazon.awssdk.http.apache.ApacheHttpClient;
import software.amazon.awssdk.metrics.MetricCollection;
import software.amazon.awssdk.metrics.MetricPublisher;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3Configuration;
import software.amazon.awssdk.services.s3.model.DeleteObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetBucketVersioningRequest;
import software.amazon.awssdk.services.s3.model.HeadObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;

import java.io.BufferedInputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Base64;

/** Immutable L1 objects, read by range without a local object cache. */
final class ObjectStorage implements AutoCloseable {
    private static final int UPLOAD_BUFFER_BYTES = 8 << 20;
    private final S3Client client;
    private final String bucket, prefix, identity;
    private final boolean cos;
    private final Counters counters = new Counters();

    /** Process-local SDK calls/attempts; payload bytes exclude failed bodies, headers and transport overhead. */
    record Io(long calls, long attempts, long retries, long failedCalls, long apiResponseNanos,
              long rangePayloadBytes, long uploadedObjectBytes, java.util.Map<String, Long> callsByOperation) {}

    private static final class Counters implements MetricPublisher {
        private long calls, attempts, retries, failedCalls, apiResponseNanos, rangePayloadBytes, uploadedObjectBytes;
        private final java.util.Map<String, Long> operations = new java.util.TreeMap<>();
        @Override public synchronized void publish(MetricCollection metrics) {
            calls++;
            attempts += metrics.childrenWithName("ApiCallAttempt").count();
            retries += metrics.metricValues(CoreMetric.RETRY_COUNT).stream().mapToLong(Integer::longValue).sum();
            if (metrics.metricValues(CoreMetric.API_CALL_SUCCESSFUL).contains(false)) failedCalls++;
            apiResponseNanos += metrics.metricValues(CoreMetric.API_CALL_DURATION).stream().mapToLong(Duration::toNanos).sum();
            for (var operation : metrics.metricValues(CoreMetric.OPERATION_NAME)) operations.merge(operation, 1L, Long::sum);
        }
        synchronized void range(long bytes) { rangePayloadBytes += bytes; }
        synchronized void upload(long bytes) { uploadedObjectBytes += bytes; }
        synchronized Io snapshot() {
            return new Io(calls, attempts, retries, failedCalls, apiResponseNanos,
                    rangePayloadBytes, uploadedObjectBytes, java.util.Map.copyOf(operations));
        }
        @Override public void close() {}
    }

    Io io() { return counters.snapshot(); }

    ObjectStorage(StorageConfig config) throws IOException {
        this(client(config), config.bucket(), config.objectPrefix(), config.identity(), config.l1Uri().getScheme());
    }

    ObjectStorage(S3Client client, String bucket, String prefix, String identity, String scheme) throws IOException {
        this.client = java.util.Objects.requireNonNull(client);
        this.bucket = bucket;
        this.prefix = prefix.endsWith("/") ? prefix : prefix + "/";
        this.identity = identity;
        cos = "cos".equals(scheme);
        if (cos) {
            try {
                var versioning = client.getBucketVersioning(GetBucketVersioningRequest.builder().bucket(bucket)
                        .overrideConfiguration(c -> c.addMetricPublisher(counters)).build());
                if (!versioning.sdkHttpResponse().isSuccessful() || versioning.statusAsString() != null)
                    throw new IOException("COS L1 requires bucket versioning to have never been enabled");
            } catch (SdkException error) {
                client.close();
                throw new IOException("Cannot verify COS bucket versioning", error);
            } catch (IOException error) {
                client.close();
                throw error;
            }
        }
    }

    private static S3Client client(StorageConfig config) throws IOException {
        String access = credential(config.accessKeyEnv(), true), secret = credential(config.secretKeyEnv(), true);
        String token = credential(config.sessionTokenEnv(), false);
        try {
            return S3Client.builder().endpointOverride(config.endpoint()).region(Region.of(config.region()))
                    .httpClientBuilder(ApacheHttpClient.builder().maxConnections(
                            Math.max(50, StorageConfig.HTTP_WORKERS + IndexStore.SUBCOMPACTIONS + 1)))
                    .credentialsProvider(StaticCredentialsProvider.create(token.isEmpty()
                            ? AwsBasicCredentials.create(access, secret) : AwsSessionCredentials.create(access, secret, token)))
                    .serviceConfiguration(S3Configuration.builder().pathStyleAccessEnabled(config.pathStyle())
                            .chunkedEncodingEnabled(false).build())
                    .overrideConfiguration(c -> c.apiCallTimeout(Duration.ofMinutes(3)).apiCallAttemptTimeout(Duration.ofMinutes(1)))
                    .build();
        } catch (SdkException error) { throw new IOException("Cannot open L1 object storage", error); }
    }

    String identity() { return identity; }

    SortedRun.Input open(String name, long expectedBytes) throws IOException {
        String key = key(name);
        if (expectedBytes < 1) throw new IOException("Invalid L1 object length");
        final String etag;
        try {
            var head = client.headObject(HeadObjectRequest.builder().bucket(bucket).key(key)
                    .overrideConfiguration(c -> c.addMetricPublisher(counters)).build());
            etag = head.eTag();
            if (!head.sdkHttpResponse().isSuccessful() || head.contentLength() == null || head.contentLength() != expectedBytes
                    || etag == null || etag.isBlank()) throw new IOException("L1 object identity or length differs from its layout: " + name);
        } catch (SdkException error) { throw new IOException("Cannot inspect L1 object " + name, error); }
        return new SortedRun.Input() {
            private boolean closed;
            @Override public long size() throws IOException {
                if (closed) throw new IOException("L1 object is closed");
                return expectedBytes;
            }
            @Override public ByteBuffer read(int length, long position) throws IOException {
                if (closed) throw new IOException("L1 object is closed");
                if (length < 0 || position < 0 || position > expectedBytes || length > expectedBytes - position)
                    throw new IOException("Read outside L1 object bounds");
                if (length == 0) return ByteBuffer.allocate(0);
                String range = "bytes=" + position + "-" + (position + length - 1);
                String contentRange = "bytes " + position + "-" + (position + length - 1) + "/" + expectedBytes;
                try (var response = client.getObject(GetObjectRequest.builder().bucket(bucket).key(key).range(range).ifMatch(etag)
                        .overrideConfiguration(c -> c.addMetricPublisher(counters)).build())) {
                    try {
                        var headers = response.response();
                        if (headers.sdkHttpResponse().statusCode() != 206 || !contentRange.equals(headers.contentRange())
                                || !etag.equals(headers.eTag()) || headers.contentLength() == null || headers.contentLength() != length)
                            throw new IOException("Invalid L1 range response for " + name);
                        byte[] bytes = response.readNBytes(length);
                        if (bytes.length != length || response.read() != -1) throw new IOException("Truncated or oversized L1 range for " + name);
                        counters.range(bytes.length);
                        return ByteBuffer.wrap(bytes);
                    } catch (IOException | RuntimeException error) {
                        response.abort();
                        throw error;
                    }
                } catch (SdkException error) { throw new IOException("Cannot read L1 object " + name, error); }
            }
            @Override public void close() { closed = true; }
        };
    }

    void upload(String name, Path cfsFile) throws IOException {
        String key = key(name);
        long bytes = Files.size(cfsFile);
        if (bytes < 1 || bytes > 5_000_000_000L)
            throw new IOException("L1 single-object upload requires 1..5,000,000,000 bytes; a key history must fit one object");
        String md5 = contentMd5(cfsFile);
        var request = PutObjectRequest.builder().bucket(bucket).key(key).contentLength(bytes).contentMD5(md5)
                .overrideConfiguration(c -> {
                    c.addMetricPublisher(counters);
                    // Large CFS-backed bodies need a separate budget from metadata/range requests.
                    c.apiCallAttemptTimeout(Duration.ofMinutes(5)).apiCallTimeout(Duration.ofMinutes(10));
                    if (cos) c.putHeader("x-cos-forbid-overwrite", "true");
                });
        if (!cos) request.ifNoneMatch("*");
        try {
            var streams = ContentStreamProvider.fromInputStreamSupplier(() -> {
                try { return new BufferedInputStream(Files.newInputStream(cfsFile), UPLOAD_BUFFER_BYTES); }
                catch (IOException error) { throw new UncheckedIOException(error); }
            });
            var result = client.putObject(request.build(),
                    RequestBody.fromContentProvider(streams, bytes, "application/octet-stream"));
            if (!result.sdkHttpResponse().isSuccessful() || result.eTag() == null || result.eTag().isBlank())
                throw new IOException("L1 upload did not return an object identity: " + name);
            counters.upload(bytes);
            var head = client.headObject(HeadObjectRequest.builder().bucket(bucket).key(key)
                    .overrideConfiguration(c -> c.addMetricPublisher(counters)).build());
            if (!head.sdkHttpResponse().isSuccessful() || head.contentLength() == null || head.contentLength() != bytes
                    || !result.eTag().equals(head.eTag())) throw new IOException("L1 upload verification failed: " + name);
        } catch (SdkException | UncheckedIOException error) { throw new IOException("Cannot upload L1 object " + name, error); }
    }

    private static String contentMd5(Path path) throws IOException {
        try {
            var digest = MessageDigest.getInstance("MD5");
            try (var input = Files.newInputStream(path)) {
                byte[] buffer = new byte[UPLOAD_BUFFER_BYTES];
                for (int length; (length = input.read(buffer)) != -1;) digest.update(buffer, 0, length);
            }
            return Base64.getEncoder().encodeToString(digest.digest());
        } catch (NoSuchAlgorithmException impossible) { throw new AssertionError(impossible); }
    }

    /** Only unreferenced failed-compaction outputs may be removed here. */
    void delete(String name) throws IOException {
        try {
            var result = client.deleteObject(DeleteObjectRequest.builder().bucket(bucket).key(key(name))
                    .overrideConfiguration(c -> c.addMetricPublisher(counters)).build());
            if (!result.sdkHttpResponse().isSuccessful()) throw new IOException("L1 object deletion failed: " + name);
        } catch (SdkException error) { throw new IOException("Cannot delete L1 object " + name, error); }
    }

    private String key(String name) throws IOException {
        if (name == null || !name.matches("[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\\.sst"))
            throw new IOException("Invalid immutable L1 object name");
        return prefix + name;
    }

    private static String credential(String variable, boolean required) throws IOException {
        String value = variable == null ? null : System.getenv(variable);
        if (value == null || value.isEmpty()) {
            if (required) throw new IOException("Environment variable " + variable + " is not set");
            return "";
        }
        return value;
    }

    @Override public void close() { client.close(); }
}
