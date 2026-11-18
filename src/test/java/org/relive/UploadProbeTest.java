package org.relive;

import java.nio.file.Files;
import java.util.UUID;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import static org.junit.Assert.*;

public class UploadProbeTest {
    @Rule public TemporaryFolder temporary = new TemporaryFolder();

    @Test public void streamedReadbackChecksEveryByteAndSourceLength() throws Exception {
        try (var http = new TestStores.FakeS3(); var storage = new ObjectStorage(http.client(), "bucket", "prefix", "test", "s3")) {
            var file = temporary.newFile().toPath();
            byte[] bytes = new byte[(1 << 20) + 17];
            for (int i = 0; i < bytes.length; i++) bytes[i] = (byte) (i ^ i >>> 9);
            Files.write(file, bytes);
            String name = UUID.randomUUID() + ".sst";
            storage.upload(name, file);
            String expected = java.util.HexFormat.of().formatHex(
                    java.security.MessageDigest.getInstance("SHA-256").digest(bytes));
            assertEquals(expected, UploadProbe.verify(storage, name, file, bytes.length));
            bytes[1 << 20] ^= 1;
            http.objects.put("/bucket/prefix/" + name, bytes);
            assertThrows(AssertionError.class, () -> UploadProbe.verify(storage, name, file, bytes.length));
            Files.write(file, new byte[]{1});
            assertThrows(AssertionError.class, () -> UploadProbe.verify(storage, name, file, bytes.length));
            Files.write(file, java.util.Arrays.copyOf(bytes, bytes.length + 1));
            assertTrue(assertThrows(AssertionError.class,
                    () -> UploadProbe.verify(storage, name, file, bytes.length)).getMessage().contains("grew"));
        }
    }
}
