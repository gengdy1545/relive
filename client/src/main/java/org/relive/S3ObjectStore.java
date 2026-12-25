package org.relive;

import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsSessionCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.checksums.RequestChecksumCalculation;
import software.amazon.awssdk.core.checksums.ResponseChecksumValidation;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.http.apache.ApacheHttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3Configuration;

import java.io.IOException;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/** S3-compatible storage (AWS S3 or COS). Objects are written once under unique keys and never overwritten. */
final class S3ObjectStore implements ObjectStore {
    private static final int SHARED_MAX_CONNECTIONS = 128;
    private static final Map<PoolKey, SharedClient> POOL = new HashMap<>();

    private record PoolKey(URI endpoint, String region, boolean pathStyle,
                           String accessKey, String secretKey, String sessionToken) {
        @Override public String toString() {
            return "PoolKey[endpoint=" + endpoint + ", region=" + region + ", pathStyle=" + pathStyle + "]";
        }
    }

    private static final class SharedClient {
        final PoolKey key;
        final S3Client client;
        final AtomicInteger refs = new AtomicInteger(1);

        SharedClient(PoolKey key, S3Client client) {
            this.key = key;
            this.client = client;
        }

        boolean tryAcquire() {
            while (true) {
                int current = refs.get();
                if (current <= 0) return false;
                if (refs.compareAndSet(current, current + 1)) return true;
            }
        }

        void release() {
            if (refs.decrementAndGet() != 0) return;
            if (key != null) {
                synchronized (POOL) { POOL.remove(key, this); }
            }
            client.close();
        }
    }

    private final SharedClient shared;
    private final S3Client client;
    private final String bucket, prefix;
    private final AtomicBoolean closed = new AtomicBoolean();

    S3ObjectStore(S3Client client, String bucket, String prefix) {
        this(new SharedClient(null, client), bucket, prefix);
    }

    private S3ObjectStore(SharedClient shared, String bucket, String prefix) {
        this.shared = shared;
        this.client = shared.client;
        this.bucket = bucket;
        this.prefix = prefix;
    }

    static S3ObjectStore connect(ReliveClientConfig.ObjectStorage config) throws IOException {
        var access = credential(config.accessKeyEnv());
        var secret = credential(config.secretKeyEnv());
        var token = config.sessionTokenEnv() == null ? null : credential(config.sessionTokenEnv());
        return connectPooled(config.endpoint(), config.region(), config.pathStyle(), access, secret, token,
                config.bucket(), config.prefix(), () -> {
                    var builder = S3Client.builder().region(Region.of(config.region()))
                            .credentialsProvider(StaticCredentialsProvider.create(token == null
                                    ? AwsBasicCredentials.create(access, secret)
                                    : AwsSessionCredentials.create(access, secret, token)))
                            .serviceConfiguration(S3Configuration.builder().pathStyleAccessEnabled(config.pathStyle())
                                    .chunkedEncodingEnabled(false).build())
                            // Other S3 implementations reject the SDK's default trailing checksums.
                            .requestChecksumCalculation(RequestChecksumCalculation.WHEN_REQUIRED)
                            .responseChecksumValidation(ResponseChecksumValidation.WHEN_REQUIRED)
                            .overrideConfiguration(c -> c.apiCallTimeout(Duration.ofMinutes(10))
                                    .apiCallAttemptTimeout(Duration.ofMinutes(5)))
                            .httpClientBuilder(ApacheHttpClient.builder()
                                    .maxConnections(SHARED_MAX_CONNECTIONS)
                                    .tcpKeepAlive(true)
                                    .connectionMaxIdleTime(Duration.ofSeconds(60))
                                    .expectContinueEnabled(false));
                    if (config.endpoint() != null) builder.endpointOverride(config.endpoint());
                    return builder.build();
                });
    }

    static S3ObjectStore connectPooled(URI endpoint, String region, boolean pathStyle, String access, String secret,
                                       String token, String bucket, String prefix,
                                       java.util.function.Supplier<S3Client> factory) throws IOException {
        var key = new PoolKey(endpoint, region, pathStyle, access, secret, token);
        SharedClient acquired;
        synchronized (POOL) {
            acquired = POOL.get(key);
            if (acquired == null || !acquired.tryAcquire()) {
                try {
                    acquired = new SharedClient(key, factory.get());
                } catch (SdkException error) {
                    throw new IOException("Cannot open object storage", error);
                }
                POOL.put(key, acquired);
            }
        }
        return new S3ObjectStore(acquired, bucket, prefix);
    }

    /** Test helper: whether two handles share one underlying pooled S3Client. */
    boolean sharesClientWith(S3ObjectStore other) {
        return other != null && this.shared == other.shared;
    }

    private static String credential(String name) throws IOException {
        String value = System.getenv(name);
        if (value == null || value.isBlank()) throw new IOException("Missing object storage credential in " + name);
        return value;
    }

    private String key(String name) { return prefix.isEmpty() ? name : prefix + "/" + name; }

    @Override public boolean supportsAsyncPut() { return true; }

    @Override public void put(String name, Path file) throws IOException {
        long bytes = Files.size(file);
        try {
            client.putObject(r -> r.bucket(bucket).key(key(name)).contentLength(bytes), RequestBody.fromFile(file));
            var stored = client.headObject(r -> r.bucket(bucket).key(key(name)));
            if (stored.contentLength() == null || stored.contentLength() != bytes)
                throw new IOException("Stored object length differs: " + name);
        } catch (SdkException error) {
            throw new IOException("Cannot store object " + name, error);
        }
    }

    /**
     * Opens without a request: the first range read binds the input to the object version it returns, after checking
     * the object's total length against the layout, and later reads require that version.
     */
    @Override public SortedRun.Input open(String name, long expectedBytes) throws IOException {
        if (expectedBytes < 1) throw new IOException("Invalid object length");
        return input(name, expectedBytes, null);
    }

    private SortedRun.Input input(String name, long expectedBytes, String pinnedVersion) {
        return new SortedRun.Input() {
            private volatile String etag = pinnedVersion;

            @Override public long size() { return expectedBytes; }

            @Override public SortedRun.Input forReader(ObjectStore objects) throws IOException {
                if (objects == S3ObjectStore.this) return this;
                // A shared directory can outlive its opener. Never switch the connection under another reader.
                if (!(objects instanceof S3ObjectStore reader) || !bucket.equals(reader.bucket)
                        || !prefix.equals(reader.prefix) || etag == null)
                    throw new IOException("Cannot reuse S3 directory for " + name);
                if (reader.shared == S3ObjectStore.this.shared) return this;
                return reader.input(name, expectedBytes, etag);
            }

            @Override public ByteBuffer read(int length, long position) throws IOException {
                if (length < 0 || position < 0 || position > expectedBytes - length)
                    throw new IOException("Read outside object bounds");
                if (length == 0) return ByteBuffer.allocate(0);
                String range = "bytes=" + position + "-" + (position + length - 1);
                String expected = etag;
                try (var response = client.getObject(r -> {
                    r.bucket(bucket).key(key(name)).range(range);
                    if (expected != null) r.ifMatch(expected);
                })) {
                    // Verify object length and ETag on every read; synchronize only on the initial bind.
                    String version = response.response().eTag();
                    String contentRange = response.response().contentRange();
                    if (expected == null) bind(version, contentRange);
                    else verify(expected, version, contentRange);
                    // The range size is known. Fill the final buffer without assembling temporary chunks.
                    byte[] bytes = new byte[length];
                    if (response.readNBytes(bytes, 0, length) != length || response.read() != -1)
                        throw new IOException("Incorrect object range length for " + name);
                    return ByteBuffer.wrap(bytes);
                } catch (SdkException error) {
                    throw new IOException("Cannot read object " + name, error);
                }
            }

            private void verify(String expected, String version, String contentRange) throws IOException {
                int slash = contentRange == null ? -1 : contentRange.lastIndexOf('/');
                if (version == null || version.isBlank() || slash < 0
                        || !contentRange.substring(slash + 1).equals(Long.toString(expectedBytes)))
                    throw new IOException("Object differs from its layout: " + name);
                if (!expected.equals(version)) throw new IOException("Object changed while it was read: " + name);
            }

            private synchronized void bind(String version, String contentRange) throws IOException {
                int slash = contentRange == null ? -1 : contentRange.lastIndexOf('/');
                if (version == null || version.isBlank() || slash < 0
                        || !contentRange.substring(slash + 1).equals(Long.toString(expectedBytes)))
                    throw new IOException("Object differs from its layout: " + name);
                if (etag == null) etag = version;
                else if (!etag.equals(version)) throw new IOException("Object changed while it was read: " + name);
            }

            @Override public void close() {}
        };
    }

    @Override public void delete(String name) throws IOException {
        try { client.deleteObject(r -> r.bucket(bucket).key(key(name))); }
        catch (SdkException error) { throw new IOException("Cannot delete retired object " + name, error); }
    }

    @Override public void close() {
        if (closed.compareAndSet(false, true)) shared.release();
    }
}
