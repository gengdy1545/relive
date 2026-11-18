package org.relive;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

import static org.junit.Assert.*;

public class StorageConfigTest {
    @Rule public TemporaryFolder temporary = new TemporaryFolder();

    @Test public void httpWorkersRejectInvalidOrUnboundedConcurrency() {
        assertEquals(1, StorageConfig.httpWorkers("1"));
        assertEquals(1024, StorageConfig.httpWorkers("1024"));
        assertEquals(4096, StorageConfig.httpWorkers("4096"));
        for (String invalid : new String[]{"0", "-1", "4097", "invalid"})
            assertThrows(IllegalArgumentException.class, () -> StorageConfig.httpWorkers(invalid));
    }

    @Test public void rejectsLocalOrMissingMountWithoutCreatingDirectories() throws Exception {
        Path directory = temporary.getRoot().toPath().resolve("missing/store");
        Path runtime = temporary.newFile("runtime.yaml").toPath();
        Files.writeString(runtime, """
                object_storage:
                  cos:
                    endpoint: https://cos.ap-guangzhou.myqcloud.com
                    region: ap-guangzhou
                    addressing: virtual_hosted
                    access_key_env: COS_SECRET_ID
                    secret_key_env: COS_SECRET_KEY
                """);
        Path config = temporary.newFile("storage.json").toPath();
        Files.writeString(config, Protocol.JSON.toJson(Map.of("cfs_directory", directory.toString(),
                "l1_uri", "cos://bucket/relive/index", "runtime_config", "runtime.yaml")));
        var error = assertThrows(IOException.class, () -> StorageConfig.load(config));
        assertTrue(error.getMessage(), error.getMessage().contains("NFSv4"));
        assertFalse(Files.exists(directory));
        String current = Files.readString(runtime);
        Files.writeString(runtime, current.replace("    addressing:", "    versioning: disabled\n    addressing:"));
        assertTrue(assertThrows(IOException.class, () -> StorageConfig.load(config)).getMessage()
                .contains("Unknown object-storage setting: versioning"));
        Files.writeString(runtime, current);
        Files.writeString(config, Protocol.JSON.toJson(Map.of("cfs_directory", "",
                "l1_uri", "cos://bucket/relive/index", "runtime_config", "runtime.yaml")));
        assertTrue(assertThrows(IOException.class, () -> StorageConfig.load(config)).getMessage().contains("Missing cfs_directory"));
        Files.writeString(config, "{\"cfs_directory\":\"/cfs\",\"cfs_directory\":\"/tmp\",\"l1_uri\":\"cos://bucket/index\",\"runtime_config\":\"runtime.yaml\"}");
        assertTrue(assertThrows(IOException.class, () -> StorageConfig.load(config)).getMessage().contains("Duplicate storage setting"));
    }

    @Test public void mountValidationRequiresRemoteLocksAndUncachedCrossHostMetadata() throws Exception {
        String valid = "hard,noac,lookupcache=none,local_lock=none,vers=4.1";
        StorageConfig.validateMount(Path.of("/cfs/store"), mount(valid, "nfs"));
        StorageConfig.validateMount(Path.of("/cfs/store"), mount(valid, "nfs4"));
        for (String bad : new String[]{valid.replace("hard", "soft"), valid.replace("noac,", ""),
                valid.replace("lookupcache=none,", ""), valid.replace("local_lock=none", "local_lock=all"),
                valid + ",nolock", valid + ",fsc", valid + ",soft", valid.replace("vers=4.1", "vers=3")})
            assertThrows(bad, IOException.class, () -> StorageConfig.validateMount(Path.of("/cfs/store"), mount(bad, "nfs")));
        String nestedLocal = mount(valid, "nfs4") + "\n30 22 1:1 / /cfs/local rw - ext4 /dev/disk rw";
        assertThrows(IOException.class, () -> StorageConfig.validateMount(Path.of("/cfs/local/store"), nestedLocal));
        String overmount = mount(valid, "nfs4") + "\n30 22 1:1 / /cfs rw - ext4 /dev/disk rw";
        assertThrows(IOException.class, () -> StorageConfig.validateMount(Path.of("/cfs/store"), overmount));
        assertThrows(IOException.class, () -> StorageConfig.validateMount(Path.of("/cfs/store"), mount(valid, "nfs4").replace("/cfs rw", "/cfs ro")));
        assertThrows(IOException.class, () -> StorageConfig.validateMount(Path.of("/cfs/store"), mount("rw," + valid, "nfs4").replace("/cfs rw", "/cfs ro")));
        assertThrows(IOException.class, () -> StorageConfig.validateMount(Path.of("/cfs-other/store"), mount(valid, "nfs4")));
        StorageConfig.validateMount(Path.of("/cfs mount/store"), mount(valid, "nfs4").replace("/cfs ", "/cfs\\040mount "));
    }

    @Test public void identityBindsLocationWithoutCredentials() {
        var a = connection("cos://bucket/relive/index/");
        var b = connection("cos://bucket/relive/index");
        assertEquals(a.identity(), b.identity());
        assertNotEquals(a.identity(), connection("cos://other/relive/index").identity());
        assertFalse(a.identity().contains("COS_SECRET"));
        for (String bad : new String[]{"file:///tmp/index", "cos://bucket/", "cos://bucket/../index", "cos://bucket/index?key=value"})
            assertThrows(bad, IllegalArgumentException.class, () -> connection(bad));
    }

    private static StorageConfig connection(String uri) {
        return new StorageConfig(Path.of("/cfs"), URI.create(uri), URI.create("https://cos.ap-guangzhou.myqcloud.com"),
                "ap-guangzhou", false, "COS_SECRET_ID", "COS_SECRET_KEY", null);
    }
    private static String mount(String options, String type) {
        return "20 1 1:1 / / rw - ext4 /dev/root rw\n22 20 0:2 / /cfs rw - " + type + " server:/ " + options;
    }
}
