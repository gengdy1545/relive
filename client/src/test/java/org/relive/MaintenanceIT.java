package org.relive;

import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.checksums.RequestChecksumCalculation;
import software.amazon.awssdk.core.checksums.ResponseChecksumValidation;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3Configuration;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.TreeMap;
import java.util.UUID;

import static org.junit.Assert.*;

/**
 * Clients, the maintenance round and an independent reader over the mounted filesystem, the metadata service and,
 * when RELIVE_IT_COS_BUCKET is set, real object storage.
 */
public class MaintenanceIT {
    @Rule public TemporaryFolder temporary = new TemporaryFolder(root());
    private static final Protocol.Scan ALL = new Protocol.Scan(null, false, null, false, false, 0);
    private final List<String> uploaded = new ArrayList<>();
    private final MemoryObjectStore memoryObjects = new MemoryObjectStore();
    private ReliveClientConfig.Database database;
    private ReliveClientConfig config;

    private static java.io.File root() {
        String root = System.getenv("RELIVE_IT_CFS_ROOT");
        return root == null ? null : new java.io.File(root);
    }

    private static ReliveClientConfig.Maintenance settings(long outputBytes, int lowerRuns) {
        return settings(outputBytes, lowerRuns, 4);
    }

    private static ReliveClientConfig.Maintenance settings(long outputBytes, int lowerRuns, int checkpointEvents) {
        return new ReliveClientConfig.Maintenance(1, 1L << 40, 1L << 40, 1L << 30, 4, 64L << 20, lowerRuns, 1L << 40, 1L << 30,
                outputBytes, checkpointEvents, 120_000, 30_000, 3_600_000);
    }

    @Before public void initialize() throws Exception {
        database = new ReliveClientConfig.Database("dynamodb", "relive_it", UUID.randomUUID().toString(),
                URI.create(System.getenv("RELIVE_DYNAMODB_ENDPOINT")), "us-east-1", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY",
                null, 2000, 2);
        config = config(settings(200_000, 2), objects());
        try (var store = DynamoMetaStore.connect(database)) {
            store.ensureTable(5000);
            ReliveClient.initialize(config, store);
        }
    }

    private ReliveClientConfig.ObjectStorage objects() {
        String bucket = System.getenv("RELIVE_IT_COS_BUCKET");
        return bucket == null ? null : new ReliveClientConfig.ObjectStorage(URI.create("https://cos-internal.ap-guangzhou.tencentcos.cn"),
                "ap-guangzhou", bucket, "sibench/work/index/relive/it-" + UUID.randomUUID(), false, "COS_SECRET_ID", "COS_SECRET_KEY", null);
    }

    private ReliveClientConfig config(ReliveClientConfig.Maintenance maintenance, ReliveClientConfig.ObjectStorage objects) {
        return new ReliveClientConfig(temporary.getRoot().toPath(), "demo", List.of("a"), database, 12, 5000,
                SegmentFormat.MAX_PAYLOAD_BYTES, 64 * 1024, 1_000_000, 30_000, 64 << 20, 256 * 1024, objects, maintenance);
    }

    private DynamoMetaStore store() throws IOException { return DynamoMetaStore.connect(database); }

    /** Object storage for this test, recording what it created so it can be removed afterwards. */
    private ObjectStore store(ReliveClientConfig current) throws IOException {
        var delegate = current.objectStore() == null ? memoryObjects : S3ObjectStore.connect(current.objectStore());
        return new ObjectStore() {
            @Override public void put(String key, Path file) throws IOException {
                uploaded.add(key);
                delegate.put(key, file);
            }
            @Override public SortedRun.Input open(String key, long bytes) throws IOException { return delegate.open(key, bytes); }
            @Override public void close() { delegate.close(); }
        };
    }

    private Maintenance.ShardReport round(ReliveClientConfig current, ObjectStore objects) throws IOException {
        try (var metadata = store()) {
            var report = Maintenance.runOnce(current, Maintenance.Options.all(Path.of(System.getProperty("java.io.tmpdir"))), metadata, objects).get(0);
            assertNull(report.toString(), report.failure());
            return report;
        }
    }
    private ReliveClient open(ReliveClientConfig current) throws IOException { return ReliveClient.openExisting(current, store(), store(current), false); }

    /** Deletes only the objects this test uploaded under its own prefix. */
    @Test public void flushAndLoweringPreserveReadsAcrossClientsAndMounts() throws Exception {
        var expected = new TreeMap<String, TreeMap<Long, String>>();
        var random = new Random(23);
        var objects = store(config);
        long ts = 0;
        try {
            for (int batch = 0; batch < 3; batch++) {
                try (var first = open(config); var second = open(config)) {
                    for (int i = 0; i < 12; i++) {
                        ts++;
                        var mutations = new ArrayList<Protocol.Mutation>();
                        for (int k = 0; k < 20; k++) {
                            String key = String.format("%04x", random.nextInt(200));
                            if (expected.computeIfAbsent(key, n -> new TreeMap<>()).containsKey(ts)) continue;
                            String value = random.nextInt(9) == 0 ? null : "%02x".formatted(random.nextInt(256)).repeat(300);
                            expected.get(key).put(ts, value);
                            mutations.add(new Protocol.Mutation(key, ts, value));
                        }
                        (i % 2 == 0 ? first : second).write("a", new Protocol.Write(mutations));
                    }
                }
                assertSnapshots(expected, ts);
                var report = round(config, objects);
                assertEquals(0, report.segments().sealed());
                assertSnapshots(expected, ts);
                // A second round has nothing left to do.
                round(config, objects);
                assertSnapshots(expected, ts);
            }
            assertTrue(uploaded.toString(), !uploaded.isEmpty());
        } finally {
            objects.close();
            removeUploads();
        }
    }

    @Test public void theDynamoLayoutAndCheckpointsMatchAFullReplay() throws Exception {
        try (var client = open(config)) {
            for (int i = 0; i < 12; i++) client.write("a", new Protocol.Write(List.of(new Protocol.Mutation("0" + i % 10 + "ff", i + 1, "aa".repeat(3000)))));
        }
        var checkpointed = config(settings(200_000, 2, 1), null);
        var objects = store(checkpointed);
        try (var metadata = store()) {
            var before = metadata.head(new MetaStore.Shard("demo", "a"));
            round(checkpointed, objects);
            var head = metadata.head(new MetaStore.Shard("demo", "a"));
            assertTrue(head.checkpoint() + " after " + before.generation(), head.checkpoint() > 0);
            var layout = Layout.EMPTY;
            for (var event : metadata.events(head.shard(), 0, head.generation())) layout = layout.apply(event);
            var fromCheckpoint = metadata.checkpoint(head);
            for (var event : metadata.events(head.shard(), head.checkpoint(), head.generation())) fromCheckpoint = fromCheckpoint.apply(event);
            assertEquals(layout, fromCheckpoint);
        }
        objects.close();
    }

    private void assertSnapshots(TreeMap<String, TreeMap<Long, String>> expected, long ts) throws Exception {
        var roots = new ArrayList<Path>(List.of(config.cfsRoot()));
        if (System.getenv("RELIVE_IT_PEER_ROOT") != null && System.getenv("RELIVE_IT_CFS_ROOT") != null) {
            var relative = Path.of(System.getenv("RELIVE_IT_CFS_ROOT")).toRealPath().relativize(config.cfsRoot().toRealPath());
            roots.add(Path.of(System.getenv("RELIVE_IT_PEER_ROOT")).resolve(relative));
        }
        for (var root : roots) {
            var current = new ReliveClientConfig(root, config.index(), config.shards(), database, 12, 5000, config.maxRecordBytes(),
                    config.segmentBytes(), config.segmentRows(), config.prepareTimeoutMillis(), config.readCacheBytes(), config.readAheadBytes(),
                    config.objectStore(), config.maintenance());
            try (var reader = ReliveClient.openExisting(current, store(), store(current), false)) {
                for (long at : new long[]{1, ts / 2, ts}) {
                    var model = new TreeMap<String, String>();
                    for (var key : expected.keySet()) {
                        var version = expected.get(key).floorEntry(at);
                        if (version != null && version.getValue() != null) model.put(key, version.getValue());
                    }
                    var found = new TreeMap<String, String>();
                    reader.stream("a", new Protocol.Read(at, List.of(ALL)), new ReliveClient.ReadSink() {
                        @Override public void begin(long observed, int scans) {}
                        @Override public void entry(int scan, Protocol.Entry entry) { found.put(entry.key(), entry.value()); }
                    });
                    assertEquals(root + " ts " + at, model, found);
                }
            }
        }
    }

    /** Deletes only the objects this test uploaded under its own prefix. */
    private void removeUploads() {
        var target = config.objectStore();
        if (target == null) return;
        try (var client = S3Client.builder().region(Region.of(target.region())).endpointOverride(target.endpoint())
                .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create(
                        System.getenv(target.accessKeyEnv()), System.getenv(target.secretKeyEnv()))))
                .requestChecksumCalculation(RequestChecksumCalculation.WHEN_REQUIRED)
                .responseChecksumValidation(ResponseChecksumValidation.WHEN_REQUIRED)
                .serviceConfiguration(S3Configuration.builder().chunkedEncodingEnabled(false).build()).build()) {
            for (var key : uploaded) client.deleteObject(r -> r.bucket(target.bucket()).key(target.prefix() + "/" + key));
        }
    }

}
