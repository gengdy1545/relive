package org.relive;

import com.google.gson.Gson;
import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.yaml.snakeyaml.LoaderOptions;
import org.yaml.snakeyaml.Yaml;
import org.yaml.snakeyaml.constructor.SafeConstructor;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsSessionCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.interceptor.Context;
import software.amazon.awssdk.core.interceptor.ExecutionAttribute;
import software.amazon.awssdk.core.interceptor.ExecutionAttributes;
import software.amazon.awssdk.core.interceptor.ExecutionInterceptor;
import software.amazon.awssdk.core.retry.RetryPolicy;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.http.apache.ApacheHttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3Configuration;
import software.amazon.awssdk.services.s3.model.*;

/** Explicit, bounded COS component probe; payloads stay in memory and no CFS fallback is opened. */
public final class CosStorageProbe {
    private static final Gson JSON = new Gson();
    private static final int PAYLOAD_BYTES = 64 * 1024;
    private static final ExecutionAttribute<Map<String, Object>> CALL = new ExecutionAttribute<>("cos-probe-call");
    private static final ExecutionAttribute<Long> START = new ExecutionAttribute<>("cos-probe-start");

    private CosStorageProbe() {}

    private static void require(boolean condition, String message) throws IOException {
        if (!condition) throw new IOException(message);
    }

    private static final class Meter implements ExecutionInterceptor {
        final long start = System.nanoTime();
        final AtomicInteger attempts = new AtomicInteger();
        final AtomicLong bodyBytes = new AtomicLong();
        final List<Map<String, Object>> calls = java.util.Collections.synchronizedList(new ArrayList<>());

        @Override public void beforeExecution(Context.BeforeExecution context, ExecutionAttributes attributes) {
            var call = new LinkedHashMap<String, Object>();
            call.put("operation", context.request().getClass().getSimpleName());
            attributes.putAttribute(CALL, call);
            attributes.putAttribute(START, System.nanoTime());
            calls.add(call);
        }

        @Override public void beforeTransmission(Context.BeforeTransmission context, ExecutionAttributes attributes) {
            if (attempts.incrementAndGet() > 30 || System.nanoTime() - start > TimeUnit.SECONDS.toNanos(60))
                throw new IllegalStateException("Probe request/time budget exceeded");
            var call = attributes.getAttribute(CALL);
            call.put("method", context.httpRequest().method().name());
            call.put("path", context.httpRequest().encodedPath());
            context.httpRequest().firstMatchingHeader("x-cos-forbid-overwrite")
                    .ifPresent(value -> call.put("x-cos-forbid-overwrite", value));
            context.httpRequest().firstMatchingHeader("Authorization").ifPresent(value -> {
                var names = java.util.regex.Pattern.compile("SignedHeaders=([^, ]+)").matcher(value);
                if (names.find()) call.put("signed_header_names", List.of(names.group(1).split(";")));
            });
            long bytes = context.httpRequest().firstMatchingHeader("Content-Length").map(Long::parseLong).orElse(0L);
            call.put("request_content_length", bytes);
            if (bodyBytes.addAndGet(bytes) > 1024 * 1024) throw new IllegalStateException("Probe body-byte budget exceeded");
        }

        @Override public void afterTransmission(Context.AfterTransmission context, ExecutionAttributes attributes) {
            var call = attributes.getAttribute(CALL);
            call.put("status", context.httpResponse().statusCode());
            context.httpResponse().firstMatchingHeader("x-cos-request-id").ifPresent(value -> call.put("request_id", value));
            long bytes = context.httpResponse().firstMatchingHeader("Content-Length").map(Long::parseLong).orElse(0L);
            call.put("response_content_length", bytes);
            long body = "HEAD".equals(call.get("method")) ? 0 : bytes;
            call.put("response_body_content_length", body);
            if (bodyBytes.addAndGet(body) > 1024 * 1024) throw new IllegalStateException("Probe body-byte budget exceeded");
        }

        @Override public void afterExecution(Context.AfterExecution context, ExecutionAttributes attributes) {
            attributes.getAttribute(CALL).put("milliseconds", (System.nanoTime() - attributes.getAttribute(START)) / 1e6);
        }

        @Override public void onExecutionFailure(Context.FailedExecution context, ExecutionAttributes attributes) {
            attributes.getAttribute(CALL).put("milliseconds", (System.nanoTime() - attributes.getAttribute(START)) / 1e6);
            attributes.getAttribute(CALL).put("exception", context.exception().getClass().getSimpleName());
        }
    }

    private static String credential(String name, boolean required) throws IOException {
        String value = name == null ? null : System.getenv(name);
        if (required && (value == null || value.isBlank())) throw new IOException("Missing credential environment: " + name);
        return value;
    }

    private static S3Client client(StorageConfig config, Meter meter) throws IOException {
        String access = credential(config.accessKeyEnv(), true), secret = credential(config.secretKeyEnv(), true);
        String token = credential(config.sessionTokenEnv(), false);
        return S3Client.builder().endpointOverride(config.endpoint()).region(Region.of(config.region()))
                .credentialsProvider(StaticCredentialsProvider.create(token == null || token.isBlank()
                        ? AwsBasicCredentials.create(access, secret) : AwsSessionCredentials.create(access, secret, token)))
                .serviceConfiguration(S3Configuration.builder().pathStyleAccessEnabled(config.pathStyle()).chunkedEncodingEnabled(false).build())
                .httpClientBuilder(ApacheHttpClient.builder().connectionTimeout(Duration.ofSeconds(5))
                        .socketTimeout(Duration.ofSeconds(5)).connectionAcquisitionTimeout(Duration.ofSeconds(5)))
                .overrideConfiguration(c -> c.retryPolicy(RetryPolicy.none()).apiCallTimeout(Duration.ofSeconds(10))
                        .apiCallAttemptTimeout(Duration.ofSeconds(5)).addExecutionInterceptor(meter)).build();
    }

    private static String hash(Path file) throws Exception {
        var digest = MessageDigest.getInstance("SHA-256");
        try (var input = Files.newInputStream(file)) {
            byte[] bytes = new byte[64 * 1024];
            for (int count; (count = input.read(bytes)) != -1;) digest.update(bytes, 0, count);
        }
        return HexFormat.of().formatHex(digest.digest());
    }

    private static StorageConfig configuration(Path file, Map<String, Object> report) throws Exception {
        var document = JSON.fromJson(Files.readString(file), com.google.gson.JsonObject.class);
        Path base = file.toAbsolutePath().getParent();
        Path runtime = base.resolve(document.get("runtime_config").getAsString()).normalize();
        report.put("runtime_config", runtime.toString());
        report.put("runtime_config_sha256", hash(runtime));
        try {
            StorageConfig loaded = StorageConfig.load(file);
            report.put("production_cfs_validation", "passed");
            return loaded;
        } catch (IOException unavailable) {
            require(unavailable.getMessage().startsWith("cfs_directory requires"), "Production config failed outside the absent CFS boundary");
            report.put("production_cfs_validation", unavailable.getMessage());
        }
        // This COS-only test reads the owning settings without opening or substituting a filesystem.
        var options = new LoaderOptions(); options.setAllowDuplicateKeys(false);
        Map<?, ?> root;
        try (var reader = Files.newBufferedReader(runtime)) { root = new Yaml(new SafeConstructor(options)).load(reader); }
        var connection = (Map<?, ?>) ((Map<?, ?>) root.get("object_storage")).get("cos");
        require("disabled".equals(connection.get("versioning")), "Configured COS versioning must be disabled");
        return new StorageConfig(base.resolve(document.get("cfs_directory").getAsString()),
                URI.create(document.get("l1_uri").getAsString()), URI.create((String) connection.get("endpoint")),
                (String) connection.get("region"), "path".equals(connection.get("addressing")),
                (String) connection.get("access_key_env"), (String) connection.get("secret_key_env"), (String) connection.get("session_token_env"));
    }

    private static PutObjectResponse put(S3Client client, String bucket, String key, byte[] bytes) throws Exception {
        String md5 = Base64.getEncoder().encodeToString(MessageDigest.getInstance("MD5").digest(bytes));
        return client.putObject(PutObjectRequest.builder().bucket(bucket).key(key).contentLength((long) bytes.length)
                .contentMD5(md5).overrideConfiguration(c -> c.putHeader("x-cos-forbid-overwrite", "true")).build(),
                RequestBody.fromBytes(bytes));
    }

    private static int publish(S3Client client, String bucket, String key, byte[] bytes, CountDownLatch start) throws Exception {
        start.countDown(); require(start.await(5, TimeUnit.SECONDS), "Concurrent publishers did not start");
        try { return put(client, bucket, key, bytes).sdkHttpResponse().statusCode(); }
        catch (S3Exception conflict) { return conflict.statusCode(); }
    }

    private static String contentHash(byte[] bytes) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
    }

    private static String observedHash(ObjectStorage objects, String name) throws Exception {
        try (var input = objects.open(name, PAYLOAD_BYTES)) { return contentHash(input.read(PAYLOAD_BYTES, 0).array()); }
    }

    private static void absent(S3Client client, String bucket, String key) throws IOException {
        try {
            client.headObject(HeadObjectRequest.builder().bucket(bucket).key(key).build());
            throw new IOException("Deleted object remains visible");
        } catch (S3Exception missing) { require(missing.statusCode() == 404, "Delete observation must return 404"); }
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 4) throw new IllegalArgumentException("Expected CONFIG REPORT RELIVE_JAR PROBE_SOURCE");
        Path configFile = Path.of(args[0]), output = Path.of(args[1]);
        require(!Files.exists(output), "Report already exists");
        var report = new LinkedHashMap<String, Object>();
        var meter = new Meter();
        report.put("started_utc", Instant.now().toString());
        report.put("scope", "COS component semantics; two clients in one process; no CFS, cloud engine, performance or crash certification");
        report.put("budget", Map.of("requests", 30, "body_bytes", 1024 * 1024, "seconds", 60, "payload_bytes", PAYLOAD_BYTES));
        report.put("config", configFile.toAbsolutePath().toString());
        report.put("relive_jar", Path.of(args[2]).toAbsolutePath().toString());
        report.put("probe_source", Path.of(args[3]).toAbsolutePath().toString());
        report.put("config_sha256", hash(configFile));
        report.put("relive_jar_sha256", hash(Path.of(args[2])));
        report.put("probe_source_sha256", hash(Path.of(args[3])));
        var stages = new ArrayList<String>(); report.put("passed_checks", stages);
        Throwable failure = null;
        try {
            StorageConfig config = configuration(configFile, report);
            require("cos".equals(config.l1Uri().getScheme()), "This probe requires the configured COS connection");
            String prefix = config.objectPrefix() + "/probe-" + UUID.randomUUID() + "/";
            report.put("endpoint", config.endpoint().toString()); report.put("region", config.region());
            report.put("bucket", config.bucket()); report.put("prefix", prefix);
            report.put("addressing", config.pathStyle() ? "path" : "virtual_hosted");
            byte[] payload = new byte[PAYLOAD_BYTES], alternative = new byte[PAYLOAD_BYTES];
            for (int i = 0; i < payload.length; i++) { payload[i] = (byte) (i * 31 + 7); alternative[i] = (byte) (i * 17 + 11); }
            report.put("payload_sha256", contentHash(payload)); report.put("alternative_sha256", contentHash(alternative));
            String name = UUID.randomUUID() + ".sst", raced = UUID.randomUUID() + ".sst";
            report.put("objects", List.of(prefix + name, prefix + raced));
            try (var one = client(config, meter); var two = client(config, meter)) {
                var versioning = one.getBucketVersioning(GetBucketVersioningRequest.builder().bucket(config.bucket()).build());
                require(versioning.statusAsString() == null, "Bucket versioning has been enabled or suspended");
                stages.add("bucket_versioning_never_enabled");
                var objects = new ObjectStorage(one, config.bucket(), prefix, config.identity(), config.l1Uri().getScheme());
                var observer = new ObjectStorage(two, config.bucket(), prefix, config.identity(), config.l1Uri().getScheme());
                var written = put(one, config.bucket(), prefix + name, payload);
                var head = two.headObject(HeadObjectRequest.builder().bucket(config.bucket()).key(prefix + name).build());
                require(head.contentLength() == payload.length && written.eTag().equals(head.eTag()), "Publication HEAD identity or length mismatch");
                stages.add("content_md5_put_and_second_client_head");
                int overwriteStatus;
                try { overwriteStatus = put(two, config.bucket(), prefix + name, alternative).sdkHttpResponse().statusCode(); }
                catch (S3Exception rejected) { overwriteStatus = rejected.statusCode(); }
                report.put("sequential_overwrite_status", overwriteStatus);
                String afterOverwrite = observedHash(observer, name);
                report.put("sequential_observed_sha256", afterOverwrite);
                require(overwriteStatus == 409 || overwriteStatus == 412, "Sequential overwrite was accepted despite forbid-overwrite");
                require(afterOverwrite.equals(contentHash(payload)), "Rejected sequential overwrite changed the object");
                stages.add("sequential_no_overwrite_and_original_bytes_preserved");
                try (var input = objects.open(name, payload.length)) {
                    require(Arrays.equals(Arrays.copyOfRange(payload, 19, 272), input.read(253, 19).array()), "Production range reader returned different bytes");
                    require(Arrays.equals(Arrays.copyOfRange(payload, payload.length - 17, payload.length), input.read(17, payload.length - 17).array()), "Final-byte range differs");
                }
                stages.add("production_objectstorage_conditional_ranges_exact");
                try (var input = observer.open(name, payload.length)) {
                    require(Arrays.equals(payload, input.read(payload.length, 0).array()), "Independent client reads different bytes");
                }
                stages.add("independent_client_complete_read");
                try (var unexpected = two.getObject(GetObjectRequest.builder().bucket(config.bucket()).key(prefix + name)
                        .range("bytes=0-0").ifMatch("\"00000000000000000000000000000000\"").build())) {
                    unexpected.abort(); throw new IOException("Wrong ETag was accepted");
                } catch (S3Exception expected) { require(expected.statusCode() == 412, "Wrong ETag must return 412"); }
                stages.add("wrong_etag_rejected_412");
                var threads = Executors.newFixedThreadPool(2);
                try {
                    var start = new CountDownLatch(2);
                    var first = threads.submit(() -> publish(one, config.bucket(), prefix + raced, payload, start));
                    var second = threads.submit(() -> publish(two, config.bucket(), prefix + raced, alternative, start));
                    int firstStatus = first.get(15, TimeUnit.SECONDS), secondStatus = second.get(15, TimeUnit.SECONDS);
                    report.put("concurrent_publication_statuses", List.of(firstStatus, secondStatus));
                    String observed = observedHash(observer, raced);
                    report.put("concurrent_observed_sha256", observed);
                    boolean firstWon = firstStatus == 200, secondWon = secondStatus == 200;
                    require(firstWon != secondWon, "Concurrent immutable publication did not have exactly one winner");
                    int loser = firstWon ? secondStatus : firstStatus;
                    require(loser == 409 || loser == 412, "Losing publisher must return 409 or 412");
                    require(observed.equals(contentHash(firstWon ? payload : alternative)), "Published race winner bytes differ");
                } finally { threads.shutdownNow(); require(threads.awaitTermination(15, TimeUnit.SECONDS), "Publisher teardown timed out"); }
                stages.add("concurrent_no_overwrite_one_winner_and_exact_bytes");
                objects.delete(name); absent(two, config.bucket(), prefix + name);
                objects.delete(raced); absent(two, config.bucket(), prefix + raced);
                stages.add("production_delete_and_second_client_head_404");
                report.put("cleanup", "Both probe objects deleted and independently observed absent; no listing or prefix-wide deletion");
            }
            report.put("status", "passed");
        } catch (Throwable error) {
            failure = error;
            report.put("status", "failed");
            report.put("first_failure_class", error.getClass().getName());
            report.put("first_failure", error.getMessage());
            report.put("cleanup", "Stopped on first failure; any tiny objects under this unique prefix remain for diagnosis");
        } finally {
            report.put("finished_utc", Instant.now().toString());
            report.put("wall_seconds", (System.nanoTime() - meter.start) / 1e9);
            report.put("http_attempts", meter.attempts.get());
            report.put("http_body_content_length_sum", meter.bodyBytes.get());
            report.put("byte_scope", "HTTP declared entity body lengths with HEAD body zero, not actual network/TLS bytes; generated payloads never written to local disk");
            report.put("calls", meter.calls);
            Files.writeString(output, JSON.toJson(report) + "\n", StandardOpenOption.CREATE_NEW);
            System.out.println("COS probe " + report.get("status") + "; requests=" + meter.attempts + "; report=" + output);
        }
        if (failure != null) throw new IOException("COS probe failed; see report", failure);
    }
}
