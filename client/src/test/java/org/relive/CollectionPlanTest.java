package org.relive;

import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.attribute.FileTime;
import java.util.List;
import java.util.UUID;

import static org.junit.Assert.*;

/**
 * Retirement records and collection plans: a replaced file is a candidate only after the grace, counted from a time no
 * earlier than its replacement's landing; unpublished files are in progress or orphans; nothing is deleted.
 */
public class CollectionPlanTest {
    @Rule public TemporaryFolder temporary = new TemporaryFolder();
    private MemoryMetaStore store;
    private MemoryObjectStore objects;
    private MetaStore.Shard shard;

    @Before public void initialize() throws IOException {
        store = new MemoryMetaStore();
        objects = new MemoryObjectStore();
        ReliveClient.initialize(config(ReliveClientConfig.Reads.DEFAULTS), store);
        shard = new MetaStore.Shard("demo", "a");
    }

    private static ReliveClientConfig.Maintenance settings() {
        return new ReliveClientConfig.Maintenance(1, 1L << 40, 1L << 40, 1L << 30, 4, 1L << 20, 1, 1L << 40, 1L << 30,
                1_000_000, 1_000_000, 60_000, 60_000, 0);
    }

    private ReliveClientConfig config(ReliveClientConfig.Reads reads) {
        var database = new ReliveClientConfig.Database("dynamodb", "unused", "ns", URI.create("http://127.0.0.1:1"), "us-east-1",
                null, null, null, 2000, 2);
        return new ReliveClientConfig(temporary.getRoot().toPath(), "demo", List.of("a"), database, 12, 500,
                SegmentFormat.MAX_PAYLOAD_BYTES, 64 * 1024, 1_000_000, 30_000, 64 << 20, 256 * 1024, null, settings(), reads);
    }

    /** The shortest grace for the index-wide A = 5 s, Q = 1 s and ε = 0. */
    private static final ReliveClientConfig.Reads SHORT = new ReliveClientConfig.Reads("adaptive", "direct",
            1_000, 6_001, 0, ReliveClientConfig.Reads.DEFAULTS.layoutCacheBytes());

    private java.nio.file.Path storage() throws IOException {
        return temporary.getRoot().toPath().resolve(store.catalog("demo").orElseThrow().storageId().toString());
    }

    /** Writes rows from two clients that rotate, then closes them so every segment is sealed. */
    private void writeAndSeal(ReliveClientConfig config) throws IOException {
        try (var one = new SealedFixtureWriter(storage(), store, shard, config.segmentBytes());
             var two = new SealedFixtureWriter(storage(), store, shard, config.segmentBytes())) {
            for (int i = 0; i < 120; i++) {
                var client = i % 2 == 0 ? one : two;
                client.write(List.of(new Protocol.Mutation(String.format("%04d", i), 1, "ab".repeat(400))));
            }
        }
    }

    private Maintenance.ShardReport round(ReliveClientConfig config, boolean flush, boolean lower, boolean plan) throws IOException {
        var options = new Maintenance.Options(List.of(), temporary.getRoot().toPath(), flush, lower, false, plan);
        var report = Maintenance.runOnce(config, options, store, objects).get(0);
        assertNull(String.valueOf(report.failure()), report.failure());
        return report;
    }

    private Maintenance.Collection plan(ReliveClientConfig config) throws IOException {
        return round(config, false, false, true).collection();
    }

    private static int retiredFiles(List<MetaStore.Retirement> retirements) {
        return retirements.stream().mapToInt(r -> r.files().size()).sum();
    }

    @Test public void publishedReplacementsAreRecordedAndProtectedForTheGrace() throws IOException {
        var config = config(ReliveClientConfig.Reads.DEFAULTS);
        writeAndSeal(config);
        long before = System.currentTimeMillis();
        var report = round(config, true, true, true);
        assertTrue(report.tasks().stream().allMatch(task -> task.phases().get("retirement_recorded") == 1L));
        var retirements = store.retirements(shard);
        assertEquals(report.tasks().size(), retirements.size());
        for (var retirement : retirements) {
            assertFalse(retirement.backfilled());
            assertTrue("recorded after the publication", retirement.confirmedAt() >= before);
        }
        var plan = report.collection();
        assertEquals(retiredFiles(retirements), plan.protectedByGrace());
        assertEquals(0, plan.eligible());
        assertEquals(0, plan.backfilled());
        assertEquals(900_000, plan.graceMillis());
        assertTrue(plan.files().stream().allMatch(file -> file.reason().startsWith("protected")));
        // Every replaced file is still in place: the plan deletes nothing.
        for (var retirement : retirements)
            for (var file : retirement.files()) {
                if (file.startsWith("segment:")) assertTrue(Files.exists(storage().resolve(file.substring(8) + ".seg")));
                if (file.startsWith("l0:")) assertTrue(Files.exists(storage().resolve(file.substring(3) + ".sst")));
            }
    }

    @Test public void retiredFilesBecomeCandidatesOnlyAfterTheGrace() throws Exception {
        var config = config(SHORT);
        writeAndSeal(config);
        round(config, true, true, false);
        var early = plan(config);
        assertEquals(0, early.eligible());
        assertTrue(early.protectedByGrace() > 0);
        Thread.sleep(SHORT.retiredGraceMillis() + 100);
        var late = plan(config);
        assertEquals(early.protectedByGrace(), late.eligible());
        assertEquals(0, late.protectedByGrace());
        assertTrue(late.eligibleBytes() > 0);
        assertTrue("objects in level 1 are not listed", late.files().stream()
                .filter(file -> file.file().startsWith("l1:")).allMatch(file -> file.reason().contains("not checked")));
    }

    @Test public void aMissingRecordIsBackfilledWithATimeAfterThePlansHeadRead() throws IOException {
        var config = config(ReliveClientConfig.Reads.DEFAULTS);
        writeAndSeal(config);
        store.refuseRetirements = true;
        var report = round(config, true, false, false);
        store.refuseRetirements = false;
        assertEquals(0L, (long) report.tasks().get(0).phases().get("retirement_recorded"));
        assertEquals(List.of(), store.retirements(shard));
        long before = System.currentTimeMillis();
        var plan = plan(config);
        assertEquals(1, plan.backfilled());
        var retirement = store.retirements(shard).get(0);
        assertTrue(retirement.backfilled());
        assertTrue(retirement.confirmedAt() >= before);
        assertEquals(retirement.files().size(), plan.protectedByGrace());
        // A second plan finds the record and backfills nothing.
        assertEquals(0, plan(config).backfilled());
    }

    @Test public void unpublishedFilesAreInProgressWhileYoungAndOrphansAfter() throws IOException {
        var config = config(ReliveClientConfig.Reads.DEFAULTS);
        writeAndSeal(config);
        var stray = storage().resolve(UUID.randomUUID() + ".sst");
        Files.write(stray, new byte[100]);
        var young = plan(config);
        assertEquals(1, young.inProgress());
        assertEquals(0, young.orphans());
        Files.setLastModifiedTime(stray, FileTime.fromMillis(System.currentTimeMillis() - 3_600_000));
        var old = plan(config);
        assertEquals(0, old.inProgress());
        assertEquals(1, old.orphans());
        assertEquals(100, old.orphanBytes());
        assertEquals(0, old.eligible());
        assertTrue(old.files().stream().anyMatch(file -> file.reason().startsWith("orphan")));
        assertTrue(Files.exists(stray));
    }

    @Test public void aReferencedFileIsNeverACandidate() throws Exception {
        var config = config(SHORT);
        writeAndSeal(config);
        var layout = Layout.EMPTY;
        for (var event : store.events(shard, 0, store.head(shard).generation())) layout = layout.apply(event);
        var referenced = layout.segments().iterator().next().id();
        store.retire(shard, new MetaStore.Retirement(1, UUID.randomUUID(), List.of("segment:" + referenced), 1, false));
        Thread.sleep(5);
        var plan = plan(config);
        assertEquals(1, plan.referenced());
        assertEquals(0, plan.eligible());
    }

    @Test public void theMetadataCensusCountsWhatTheLogKeeps() throws IOException {
        var config = config(ReliveClientConfig.Reads.DEFAULTS);
        writeAndSeal(config);
        var census = plan(config).metadata();
        assertEquals(store.generation(shard), (long) census.get("events"));
        assertEquals(store.generation(shard), (long) census.get("markers"));
        assertEquals(0L, (long) census.get("head_checkpoint"));
    }

    @Test public void retirementsAreRecordedOncePerGeneration() throws IOException {
        var event = UUID.randomUUID();
        var first = new MetaStore.Retirement(3, event, List.of("l0:" + UUID.randomUUID()), 10, false);
        assertEquals(first, store.retire(shard, first));
        assertEquals("a retry returns the stored record", first,
                store.retire(shard, new MetaStore.Retirement(3, event, first.files(), 20, true)));
        assertThrows(IOException.class, () -> store.retire(shard,
                new MetaStore.Retirement(3, UUID.randomUUID(), first.files(), 30, false)));
        assertThrows(IllegalArgumentException.class, () -> new MetaStore.Retirement(3, event, List.of("bogus"), 10, false));
    }
}
