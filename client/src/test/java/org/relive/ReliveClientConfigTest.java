package org.relive;

import org.junit.Test;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Path;
import java.util.List;

import static org.junit.Assert.*;

public class ReliveClientConfigTest {
    @Test public void lowerBatchCannotOverrideTheHardLimit() throws Exception {
        var base = java.nio.file.Files.readString(Path.of("../config/client.yaml"))
                .replace("lower_max_input_bytes: 536870912", "lower_max_input_bytes: 100");
        var temp = java.nio.file.Files.createTempFile("batch", ".yaml");
        try {
            java.nio.file.Files.writeString(temp, base);
            assertEquals(100, ReliveClientConfig.load(temp).maintenance().lowerBatchBytes());
            for (long target : new long[]{50, 0, 101}) {
                java.nio.file.Files.writeString(temp, base.replace("maintenance:\n", "maintenance:\n  lower_batch_bytes: " + target + "\n"));
                if (target == 50) assertEquals(target, ReliveClientConfig.load(temp).maintenance().lowerBatchBytes());
                else assertThrows(IOException.class, () -> ReliveClientConfig.load(temp));
            }
        } finally {
            java.nio.file.Files.deleteIfExists(temp);
        }
    }

    @Test public void groupCommitIsOptInAndBounded() throws Exception {
        var example = Path.of("../config/client.yaml");
        assertEquals(new ReliveClientConfig.GroupCommit(0, 4), ReliveClientConfig.load(example).groupCommit());
        var temp = java.nio.file.Files.createTempFile("group-commit", ".yaml");
        try {
            var base = java.nio.file.Files.readString(example) + "\ngroup_commit: ";
            java.nio.file.Files.writeString(temp, base + "{max_wait_us: 1000, target_requests: 3}\n");
            assertEquals(new ReliveClientConfig.GroupCommit(1000, 3), ReliveClientConfig.load(temp).groupCommit());
            for (String invalid : List.of("max_wait_us: -1", "max_wait_us: 100001", "max_wait_ms: 1",
                    "target_requests: 1", "target_requests: 10001", "max_wait_us: 0.5")) {
                java.nio.file.Files.writeString(temp, base + "{" + invalid + "}\n");
                assertThrows(IOException.class, () -> ReliveClientConfig.load(temp));
            }
        } finally {
            java.nio.file.Files.deleteIfExists(temp);
        }
    }

    @Test public void exampleAndMountPolicies() throws Exception {
        var config = ReliveClientConfig.load(Path.of("../config/client.yaml"));
        assertEquals(List.of("default"), config.shards());
        assertEquals(URI.create("http://127.0.0.1:8000"), config.metastore().endpoint());
        assertEquals(256L << 20, config.segmentBytes());
        assertEquals(1_200_000, config.segmentRows());
        assertEquals(SegmentFormat.MAX_PAYLOAD_BYTES, config.maxRecordBytes());
        assertEquals(64L << 20, config.maintenance().sstBytes());
        assertEquals(4, config.maintenance().flushConcurrency());
        assertEquals("relive", config.objectStore().prefix());
        assertEquals(256, config.maintenance().checkpointEvents());
        // A record cannot exceed the format's limit, whatever the segment size.
        assertThrows(IllegalArgumentException.class, () -> new ReliveClientConfig(config.cfsRoot(), config.index(), config.shards(),
                config.metastore(), 12, 5000, SegmentFormat.MAX_PAYLOAD_BYTES + 1, 256L << 20, 1_000_000, 30_000, 64L << 20, 256 * 1024,
                null, config.maintenance()));

        var path = Path.of("/mnt/cfs/relive");
        String cached = "43 38 0:47 / /mnt/cfs rw,relatime - nfs4 files:/ rw,vers=4.1,hard,local_lock=none";
        ReliveClientConfig.validateMount(path, cached);
        assertThrows(IOException.class, () -> ReliveClientConfig.validateMount(path, cached.replace("hard", "soft")));
        assertThrows(IOException.class, () -> ReliveClientConfig.validateMount(path, cached.replace("nfs4", "ext4")));
        for (String uncached : List.of("noac", "lookupcache=none", "actimeo=0"))
            assertThrows(IOException.class, () -> ReliveClientConfig.validateMount(path, cached + "," + uncached));
    }

    @Test public void readSettingsKeepTheGraceAboveLayoutAgeQueryAndSkew() throws Exception {
        var defaults = ReliveClientConfig.Reads.DEFAULTS;
        assertEquals("adaptive", defaults.tailReads());
        assertEquals("direct", defaults.sameMount());
        assertTrue(defaults.retiredGraceMillis() > MetaStore.LAYOUT_MAX_AGE_MS + defaults.queryMaxMillis() + defaults.clockSkewMillis());
        assertThrows(IllegalArgumentException.class, () -> new ReliveClientConfig.Reads("adaptive", "direct",
                600_000, 610_000, 5_000, defaults.layoutCacheBytes()));
        new ReliveClientConfig.Reads("adaptive", "direct", 600_000, 610_001, 5_000, defaults.layoutCacheBytes());
        assertThrows(IllegalArgumentException.class, () -> new ReliveClientConfig.Reads("adaptive", "shared",
                600_000, 900_000, 5_000, defaults.layoutCacheBytes()));

        var file = java.nio.file.Files.createTempFile("relive-reads", ".yaml");
        try {
            java.nio.file.Files.writeString(file, java.nio.file.Files.readString(Path.of("../config/client.yaml"))
                    + "\nreads:\n  same_mount: page_cache\n"
                    + "  query_max_ms: 2000\n  retired_grace_ms: 8000\n  clock_skew_ms: 500\n");
            var reads = ReliveClientConfig.load(file).reads();
            assertEquals(new ReliveClientConfig.Reads("adaptive", "page_cache", 2000, 8000, 500, defaults.layoutCacheBytes()), reads);
            java.nio.file.Files.writeString(file, java.nio.file.Files.readString(Path.of("../config/client.yaml"))
                    + "\nreads:\n  query_max_ms: 2000\n  retired_grace_ms: 7500\n  clock_skew_ms: 500\n");
            var rejected = assertThrows(IOException.class, () -> ReliveClientConfig.load(file));
            assertTrue(rejected.getCause() instanceof IllegalArgumentException);
        } finally {
            java.nio.file.Files.delete(file);
        }
    }

    @Test public void segmentLimitsIncludeOneCompleteRecordOfOverrun() throws Exception {
        var config = ReliveClientConfig.load(Path.of("../config/client.yaml"));
        // 1,073,741,823 is the maintenance reader's maximum. The final record may start one byte below the threshold.
        long maximum = 1_065_353_208;
        assertEquals(1_073_741_823L, maximum - 1 + 8_388_608 + 8);
        assertEquals(maximum, limits(config, 8_388_608, maximum, 1_000_000, 30_000).segmentBytes());
        assertThrows(IllegalArgumentException.class, () -> limits(config, 8_388_608, maximum + 1, 1_000_000, 30_000));
        // A smaller configured record allows a correspondingly larger byte threshold.
        long smallerRecordMaximum = 1_073_676_280;
        assertEquals(1_073_741_823L, smallerRecordMaximum - 1 + 65_536 + 8);
        limits(config, 65_536, smallerRecordMaximum, 1, 30_000);
        assertThrows(IllegalArgumentException.class, () -> limits(config, 65_536, smallerRecordMaximum + 1, 1, 30_000));
        assertThrows(IllegalArgumentException.class, () -> limits(config, 65_536, 65_536, 0, 30_000));
        assertThrows(IllegalArgumentException.class, () -> limits(config, 65_536, 65_536, Long.MAX_VALUE, 30_000));
    }

    @Test public void preparationBudgetIncludesTheClockSafeWaitAndPreparationAllowance() throws Exception {
        var config = ReliveClientConfig.load(Path.of("../config/client.yaml"));
        assertEquals(5000, MetaStore.LAYOUT_MAX_AGE_MS);
        assertEquals(5200, MetaStore.READY_WAIT_MS);
        // At +/-1000 ppm, the shortest writer wait exceeds the longest reader age by more than 189 ms.
        assertTrue((MetaStore.READY_WAIT_MS * 999 - MetaStore.LAYOUT_MAX_AGE_MS * 1001) * 1000 > 189L * 1001 * 999);
        assertThrows(IllegalArgumentException.class, () -> limits(config, 65_536, 65_536, 1, 6200));
        assertEquals(6201, limits(config, 65_536, 65_536, 1, 6201).prepareTimeoutMillis());
    }

    @Test public void layoutRefreshPeriodIsNotClientConfigurable() throws Exception {
        var file = java.nio.file.Files.createTempFile("relive-layout-settings", ".yaml");
        try {
            java.nio.file.Files.writeString(file, java.nio.file.Files.readString(Path.of("../config/client.yaml"))
                    + "\nreads:\n  layout_refresh_ms: 500\n");
            assertThrows(IOException.class, () -> ReliveClientConfig.load(file));
        } finally {
            java.nio.file.Files.delete(file);
        }
    }

    private static ReliveClientConfig limits(ReliveClientConfig config, int record, long bytes, long rows, int timeout) {
        return new ReliveClientConfig(config.cfsRoot(), config.index(), config.shards(), config.metastore(),
                config.publicationAttempts(), config.fileVisibilityTimeoutMillis(), record, bytes, rows, timeout,
                config.readCacheBytes(), config.readAheadBytes(), config.objectStore(), config.maintenance(), config.reads());
    }

    @Test public void remoteMetadataOverridesRequireTls() {
        assertThrows(IllegalArgumentException.class, () -> database("http://10.0.0.3:8000"));
        assertEquals("https", database("https://metadata.example.org").endpoint().getScheme());
    }

    private static ReliveClientConfig.Database database(String endpoint) {
        return new ReliveClientConfig.Database("dynamodb", "relive_metadata", "dev", URI.create(endpoint),
                "us-east-1", null, null, null, 2000, 2);
    }
}
