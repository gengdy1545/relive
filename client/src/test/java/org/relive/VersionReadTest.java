package org.relive;

import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Path;
import java.util.List;

import static org.junit.Assert.*;

public class VersionReadTest {
    @Rule public TemporaryFolder temporary = new TemporaryFolder();
    private final MemoryMetaStore store = new MemoryMetaStore();
    private ReliveClientConfig config;
    private Path directory;

    @Before public void initialize() throws IOException {
        var database = new ReliveClientConfig.Database("dynamodb", "unused", "ns", URI.create("http://127.0.0.1:1"),
                "us-east-1", null, null, null, 2000, 2);
        config = new ReliveClientConfig(temporary.getRoot().toPath(), "demo", List.of("a"), database, 12, 500,
                SegmentFormat.MAX_PAYLOAD_BYTES, 1 << 20, ReliveClientConfig.DEFAULT_SEGMENT_ROWS, 30_000,
                64 << 20, 256 * 1024, null, ReliveClientConfig.Maintenance.DEFAULTS);
        directory = config.cfsRoot().resolve(ReliveClient.initialize(config, store).storageId().toString());
    }

    private void seal(Protocol.Mutation... rows) throws IOException {
        try (var writer = new SealedFixtureWriter(directory, store, new MetaStore.Shard("demo", "a"), 1 << 20)) {
            writer.write(List.of(rows));
        }
    }

    @Test public void selectsStoredTimestampAndDistinguishesDeletionAbsenceAndEmptyValue() throws IOException {
        seal(new Protocol.Mutation("01", 10, "aa"), new Protocol.Mutation("01", 30, ""));
        seal(new Protocol.Mutation("01", 20, null));
        try (var reader = ReliveClient.openExisting(config, store, true)) {
            assertNull(reader.readVersion("a", "02", Long.MAX_VALUE));
            assertNull(reader.readVersion("a", "01", 9));
            assertEquals(new Protocol.Entry("01", 10, "aa"), reader.readVersion("a", "01", 19));
            assertEquals(new Protocol.Entry("01", 20, null), reader.readVersion("a", "01", 20));
            assertEquals(new Protocol.Entry("01", 20, null), reader.readVersion("a", "01", 29));
            assertEquals(new Protocol.Entry("01", 30, ""), reader.readVersion("a", "01", Long.MAX_VALUE));
            assertEquals(6, reader.stats().queries());
            assertEquals(4L, reader.stats().reads().get("rows_returned").longValue());
        }
    }

    @Test public void pointStreamStillOmitsTombstones() throws IOException {
        seal(new Protocol.Mutation("01", 0, null), new Protocol.Mutation("02", 0, "bb"));
        try (var reader = ReliveClient.openExisting(config, store, true)) {
            assertEquals(new Protocol.Entry("01", 0, null), reader.readVersion("a", "01", 0));
            var scans = List.of(new Protocol.Scan("01", true, "01", true, false, 1),
                    new Protocol.Scan("02", true, "02", true, false, 1));
            reader.stream("a", new Protocol.Read(1, scans), new ReliveClient.ReadSink() {
                @Override public void begin(long ts, int count) {
                    assertEquals(1, ts);
                    assertEquals(2, count);
                }
                @Override public void entry(int scan, Protocol.Entry entry) {
                    assertEquals(1, scan);
                    assertEquals(new Protocol.Entry("02", 0, "bb"), entry);
                }
            });
            assertEquals(2L, reader.stats().reads().get("rows_returned").longValue());
        }
    }

    @Test public void conflictingSourcesFailTheRead() throws IOException {
        seal(new Protocol.Mutation("01", 7, null));
        seal(new Protocol.Mutation("01", 7, "aa"));
        try (var reader = ReliveClient.openExisting(config, store, true)) {
            var failure = assertThrows(IOException.class, () -> reader.readVersion("a", "01", 8));
            assertTrue(failure.getMessage().contains("Conflicting values"));
        }
    }

    @Test public void rejectsInvalidPointRequests() throws IOException {
        try (var reader = ReliveClient.openExisting(config, store, true)) {
            assertThrows(IllegalArgumentException.class, () -> reader.readVersion("b", "01", 0));
            assertThrows(IllegalArgumentException.class, () -> reader.readVersion("a", null, 0));
            assertThrows(IllegalArgumentException.class, () -> reader.readVersion("a", "", 0));
            assertThrows(IllegalArgumentException.class, () -> reader.readVersion("a", "AB", 0));
            assertThrows(IllegalArgumentException.class, () -> reader.readVersion("a", "01", -1));
            assertEquals(0, reader.stats().queries());
        }
    }
}
