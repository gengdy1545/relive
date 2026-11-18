package org.relive;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;

/** Explicit, read-only inventory of one configured experiment prefix; never a cleanup tool. */
public final class StorageInventoryProbe {
    public static void main(String[] args) throws Exception {
        if (args.length != 2) throw new IllegalArgumentException("CONFIG FRESH_REPORT");
        Path output = Path.of(args[1]);
        if (Files.exists(output)) throw new IllegalArgumentException("Report already exists");
        var config = StorageConfig.load(Path.of(args[0]));
        var report = new LinkedHashMap<String, Object>();
        report.put("prefix", config.l1Uri().toString());
        report.put("observed_at", Instant.now().toString());
        report.put("status", "failed");
        // Reuse the actual connection settings without widening the production API for a probe.
        var factory = ObjectStorage.class.getDeclaredMethod("client", StorageConfig.class);
        factory.setAccessible(true);
        try (var client = (S3Client) factory.invoke(null, config)) {
            var listed = client.listObjectsV2(ListObjectsV2Request.builder().bucket(config.bucket())
                    .prefix(config.objectPrefix() + "/").maxKeys(1000)
                    .overrideConfiguration(c -> c.apiCallTimeout(Duration.ofSeconds(30))
                            .apiCallAttemptTimeout(Duration.ofSeconds(10))).build());
            if (!listed.sdkHttpResponse().isSuccessful() || !Boolean.FALSE.equals(listed.isTruncated()))
                throw new IOException("Inventory failed or exceeded its 1000-object budget");
            long total = 0;
            var objects = new ArrayList<Object>();
            for (var item : listed.contents()) {
                if (item.key() == null || !item.key().startsWith(config.objectPrefix() + "/")
                        || item.size() == null || item.size() < 0 || item.lastModified() == null)
                    throw new IOException("Invalid inventory item");
                var row = new LinkedHashMap<String, Object>();
                row.put("key", item.key()); row.put("bytes", item.size());
                row.put("last_modified", item.lastModified().toString());
                row.put("storage_class", item.storageClassAsString());
                objects.add(row); total = Math.addExact(total, item.size());
            }
            report.put("objects", objects); report.put("bytes", total);
            report.put("logical_list_calls", 1);
            report.put("scope", "Listing snapshot; SDK attempts and prior service request/transfer totals are not measured");
            report.put("status", "passed");
        } catch (Throwable failure) {
            report.put("first_error", failure.toString());
            throw failure;
        } finally {
            Files.writeString(output, Protocol.JSON.toJson(report) + "\n");
        }
    }
}
