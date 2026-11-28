package org.relive;

import org.junit.Test;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Path;
import java.util.List;

import static org.junit.Assert.*;

public class ReliveClientConfigTest {
    @Test public void exampleAndMountPolicies() throws Exception {
        var config = ReliveClientConfig.load(Path.of("../config/client.yaml"));
        assertEquals(List.of("default"), config.shards());
        assertEquals(URI.create("http://127.0.0.1:8000"), config.metastore().endpoint());
        assertEquals(16L << 20, config.segmentBytes());
        assertEquals(SegmentFormat.MAX_PAYLOAD_BYTES, config.maxRecordBytes());
        assertEquals(64L << 20, config.maintenance().sstBytes());
        assertEquals(4, config.maintenance().flushConcurrency());
        assertEquals("relive", config.objectStore().prefix());
        assertEquals(256, config.maintenance().checkpointEvents());
        // A record cannot exceed the format's limit, whatever the segment size.
        assertThrows(IllegalArgumentException.class, () -> new ReliveClientConfig(config.cfsRoot(), config.index(), config.shards(),
                config.metastore(), 12, 5000, SegmentFormat.MAX_PAYLOAD_BYTES + 1, 1L << 30, 30_000, 64L << 20, 256 * 1024,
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
        assertTrue(defaults.retiredGraceMillis() > defaults.layoutMaxAgeMillis() + defaults.queryMaxMillis() + defaults.clockSkewMillis());
        assertThrows(IllegalArgumentException.class, () -> new ReliveClientConfig.Reads("adaptive", "direct", "process", 0,
                60_000, 600_000, 665_000, 5_000));
        new ReliveClientConfig.Reads("adaptive", "direct", "process", 0, 60_000, 600_000, 665_001, 5_000);
        assertThrows(IllegalArgumentException.class, () -> new ReliveClientConfig.Reads("adaptive", "shared", "process", 0,
                60_000, 600_000, 900_000, 5_000));

        var file = java.nio.file.Files.createTempFile("relive-reads", ".yaml");
        try {
            java.nio.file.Files.writeString(file, java.nio.file.Files.readString(Path.of("../config/client.yaml"))
                    + "\nreads:\n  same_mount: page_cache\n  layout_refresh_ms: 500\n  layout_max_age_ms: 1000\n"
                    + "  query_max_ms: 2000\n  retired_grace_ms: 4000\n  clock_skew_ms: 500\n");
            var reads = ReliveClientConfig.load(file).reads();
            assertEquals(new ReliveClientConfig.Reads("adaptive", "page_cache", "process", 500, 1000, 2000, 4000, 500), reads);
            java.nio.file.Files.writeString(file, java.nio.file.Files.readString(Path.of("../config/client.yaml"))
                    + "\nreads:\n  layout_max_age_ms: 1000\n  query_max_ms: 2000\n  retired_grace_ms: 3000\n  clock_skew_ms: 500\n");
            var rejected = assertThrows(IOException.class, () -> ReliveClientConfig.load(file));
            assertTrue(rejected.getCause() instanceof IllegalArgumentException);
        } finally {
            java.nio.file.Files.delete(file);
        }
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
