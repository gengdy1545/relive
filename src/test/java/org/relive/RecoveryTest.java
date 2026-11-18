package org.relive;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.relive.Protocol.Entry;
import static org.relive.TestStores.collect;
import static org.relive.TestStores.writeAndWait;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.Arrays;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static java.nio.file.StandardOpenOption.APPEND;
import static org.junit.Assert.*;
import static org.relive.IndexStoreTest.*;

public class RecoveryTest {
    @Rule public TemporaryFolder temporary = new TemporaryFolder();

    // Independent bytes for a write whose caller never received an ACK.
    private static byte[] unpublished() throws Exception {
        byte[] body = "{\"rows\":[{\"key\":\"01\",\"ts\":25,\"value\":\"ff\"}]}".getBytes(StandardCharsets.UTF_8);
        return ByteBuffer.allocate(body.length + 40).putInt(body.length).put(body)
                .put(MessageDigest.getInstance("SHA-256").digest(body)).putInt(0x57524954).array();
    }

    private static void history(IndexStore store) throws Exception {
        assertEquals(List.of(new Entry("01", 10, "aa")), collect(store, read(15, all())).scans().get(0));
        assertEquals(List.of(new Entry("01", 20, "bb")), collect(store, read(25, all())).scans().get(0));
        assertTrue(collect(store, read(35, all())).scans().get(0).isEmpty());
        assertEquals(List.of(new Entry("01", 40, "")), collect(store, read(45, all())).scans().get(0));
    }

    @Test public void partialAndCompleteUnpublishedAppendsNeverReplaceAcknowledgedHistory() throws Exception {
        byte[] unacknowledged = unpublished();
        for (int cut : new int[]{1, 3, 4, 17, unacknowledged.length - 1, unacknowledged.length}) {
            Path path = temporary.newFolder().toPath();
            try (var store = TestStores.open(path)) {
                writeAndWait(store, write(put("01", 40, ""), delete("01", 30), put("01", 20, "bb"), put("01", 10, "aa")));
            }
            byte[] acknowledged = Files.readAllBytes(path.resolve("journal"));
            Files.write(path.resolve("journal"), Arrays.copyOf(unacknowledged, cut), APPEND);
            try (var replacement = TestStores.open(path)) {
                history(replacement);
                assertArrayEquals(acknowledged, Files.readAllBytes(path.resolve("journal")));
                writeAndWait(replacement, write(put("01", 50, "cc")));
                assertEquals(List.of(new Entry("01", 50, "cc")), collect(replacement, read(50, all())).scans().get(0));
            }
            try (var second = TestStores.open(path)) { history(second); }
        }
    }

    @Test public void missingOrCorruptPublishedEndNeverGuessesAnAcknowledgmentBoundary() throws Exception {
        for (boolean missing : new boolean[]{true, false}) {
            Path path = temporary.newFolder().toPath();
            try (var store = TestStores.open(path)) { writeAndWait(store, write(put("01", 10, "aa"))); }
            byte[] acknowledged = Files.readAllBytes(path.resolve("journal"));
            if (missing) Files.delete(path.resolve("journal.end"));
            else Files.writeString(path.resolve("journal.end"), "{\"body\":\"8\",\"sha256\":\"bad\"}");
            assertThrows(IOException.class, () -> TestStores.open(path));
            assertArrayEquals(acknowledged, Files.readAllBytes(path.resolve("journal")));
        }
    }

    @Test public void openJournalEndHandlesObserveReplacementAndRejectOversizedOrIndirectFiles() throws Exception {
        Path path = temporary.newFolder().toPath();
        try (var first = new Metadata(path); var second = new Metadata(path)) {
            first.saveJournalEnd(8);
            assertEquals(8, second.journalEnd());
            second.saveJournalEnd(Long.MAX_VALUE);
            assertEquals(Long.MAX_VALUE, first.journalEnd());
            assertThrows(IllegalArgumentException.class, () -> first.saveJournalEnd(7));
            byte[] published = Files.readAllBytes(path.resolve("journal.end"));
            Files.write(path.resolve("journal.end"), new byte[513]);
            assertThrows(IOException.class, first::journalEnd);
            Files.delete(path.resolve("journal.end"));
            Files.write(path.resolve("indirect"), published);
            Files.createSymbolicLink(path.resolve("journal.end"), Path.of("indirect"));
            assertThrows(IOException.class, second::journalEnd);
            assertArrayEquals(published, Files.readAllBytes(path.resolve("indirect")));
        }
    }

    @Test public void openMetadataHandlesObserveLayoutReplacementWithoutFollowingSymlinks() throws Exception {
        Path path = temporary.newFolder().toPath();
        try (var first = new Metadata(path); var second = new Metadata(path)) {
            assertEquals(Layout.empty(), first.layout());
            var original = new Layout(1, 8, 0, 0, 0, 0, List.of());
            first.saveLayout(original);
            assertEquals(original, second.layout());
            var replacement = new Layout(2, 108, 72, 512, 0, 0, List.of(
                    new Layout.Run(UUID.randomUUID() + ".sst", 0, 512, new Layout.Bounds("00", "ff"))));
            second.saveLayout(replacement);
            assertEquals(replacement, first.layout());
            byte[] published = Files.readAllBytes(path.resolve("layout"));
            Files.move(path.resolve("layout"), path.resolve("indirect"));
            Files.createSymbolicLink(path.resolve("layout"), Path.of("indirect"));
            assertThrows(IOException.class, first::layout);
            second.saveLayout(original);
            assertEquals(original, first.layout());
            assertArrayEquals(published, Files.readAllBytes(path.resolve("indirect")));
        }
    }

    @Test public void unknownJournalHeaderIsRejectedWithoutChangingItsBytes() throws Exception {
        Path path = temporary.newFolder().toPath();
        try (var store = TestStores.open(path)) { writeAndWait(store, write(put("01", 10, "aa"))); }
        byte[] journal = Files.readAllBytes(path.resolve("journal"));
        assertFalse("Old writers must reject the new journal before appending without journal.end",
                Arrays.equals("RELVTS\r\n".getBytes(StandardCharsets.US_ASCII), Arrays.copyOf(journal, 8)));
        System.arraycopy("RELVTS\r\n".getBytes(StandardCharsets.US_ASCII), 0, journal, 0, 8);
        Files.write(path.resolve("journal"), journal);
        assertThrows(IOException.class, () -> TestStores.open(path));
        assertArrayEquals(journal, Files.readAllBytes(path.resolve("journal")));
    }

    @Test public void interruptedEmptyJournalInitializationCanResume() throws Exception {
        for (int length = 0; length < 8; length++) {
            Path path = temporary.newFolder().toPath();
            try (var store = TestStores.open(path)) { assertEquals(0, store.stats().walBytes()); }
            byte[] header = Files.readAllBytes(path.resolve("journal"));
            Files.write(path.resolve("journal"), Arrays.copyOf(header, length));
            try (var replacement = TestStores.open(path)) {
                writeAndWait(replacement, write(put("01", 10, "aa")));
                assertEquals(List.of(new Entry("01", 10, "aa")), collect(replacement, read(10, all())).scans().get(0));
            }
        }
    }

    @Test public void publishedLayoutSurvivesAnInterruptedJournalMarker() throws Exception {
        Path path = temporary.newFolder().toPath();
        byte[] end;
        long position;
        try (var store = TestStores.open(path)) {
            writeAndWait(store, write(put("01", 10, "aa"), delete("01", 30), put("01", 20, "bb"), put("01", 40, "")));
            end = Files.readAllBytes(path.resolve("journal.end"));
            position = Files.size(path.resolve("journal"));
            store.flush();
        }
        byte[] published = Files.readAllBytes(path.resolve("layout"));
        Files.write(path.resolve("journal.end"), end);
        byte[] journal = Files.readAllBytes(path.resolve("journal"));
        Files.write(path.resolve("journal"), Arrays.copyOf(journal, (int) position + 2));
        try (var replacement = TestStores.open(path)) {
            history(replacement);
            assertEquals(position, Files.size(path.resolve("journal")));
            assertArrayEquals(published, Files.readAllBytes(path.resolve("layout")));
        }
    }

    @Test(timeout = 20000) public void replacementAutomaticallyCompactsPublishedBacklogWithoutRequests() throws Exception {
        Path path = temporary.newFolder().toPath();
        try (var initialized = TestStores.open(path)) { assertEquals(0, initialized.stats().runCount()); }
        backlog(path);
        try (var replacement = TestStores.open(path)) { awaitMaintenance(path, replacement); }
    }

    @Test(timeout = 20000) public void idleSurvivorFindsBacklogPublishedWithoutAJournalMarker() throws Exception {
        Path path = temporary.newFolder().toPath();
        try (var survivor = TestStores.open(path)) {
            try (var lockFile = java.nio.channels.FileChannel.open(path.resolve("publish.lock"),
                    java.nio.file.StandardOpenOption.WRITE); var lock = lockFile.lock()) {
                backlog(path);
            }
            awaitMaintenance(path, survivor);
        }
    }

    @Test(timeout = 20000) public void idleCatchUpQueuesBoundedFlushWithoutWritingFilesUnderPublicationLock() throws Exception {
        Path path = temporary.newFolder().toPath();
        var entered = new java.util.concurrent.CountDownLatch(1);
        var release = new java.util.concurrent.CountDownLatch(1);
        try (var survivor = TestStores.open(path, 1024); var writer = TestStores.open(path)) {
            var worker = IndexStore.class.getDeclaredField("flusher"); worker.setAccessible(true);
            var frozen = IndexStore.class.getDeclaredField("frozen"); frozen.setAccessible(true);
            ((java.util.concurrent.ExecutorService) worker.get(survivor)).submit(() -> {
                entered.countDown();
                try { release.await(); }
                catch (InterruptedException interrupted) { Thread.currentThread().interrupt(); }
            });
            try {
                assertTrue(entered.await(2, java.util.concurrent.TimeUnit.SECONDS));
                writeAndWait(writer, write(put("01", 60, "ee"), put("01", 50, "dd"), put("01", 40, ""),
                        delete("01", 30), put("01", 20, "bb"), put("01", 10, "aa")));
                long deadline = System.nanoTime() + 8_000_000_000L;
                while (((List<?>) frozen.get(survivor)).isEmpty() && TestStores.layout(path).runs().isEmpty()
                        && System.nanoTime() < deadline) Thread.sleep(10);
                assertTrue("Idle catch-up must leave file writing to the blocked flusher", TestStores.layout(path).runs().isEmpty());
                assertEquals(1, ((List<?>) frozen.get(survivor)).size());
                writer.writeAsync(write(put("01", 80, "ff"))).get(2, java.util.concurrent.TimeUnit.SECONDS);
                history(writer);
            } finally { release.countDown(); }
            long deadline = System.nanoTime() + 5_000_000_000L;
            while (TestStores.layout(path).runs().isEmpty() && System.nanoTime() < deadline) Thread.sleep(10);
            assertFalse("The existing flusher must publish automatically", TestStores.layout(path).runs().isEmpty());
            history(survivor);
            assertEquals(List.of(new Entry("01", 80, "ff")), collect(survivor, read(80, all())).scans().get(0));
        }
    }

    private static void backlog(Path path) throws Exception {
        var runs = new ArrayList<Layout.Run>();
        for (int i = 0; i < 4; i++) {
            var rows = List.of(new SortedRun.Row("01", 40 - i * 10, i == 1 ? null : i == 0 ? "" : i == 2 ? "bb" : "aa"));
            var iterator = rows.iterator();
            runs.add(SortedRun.write(path.resolve(UUID.randomUUID() + ".sst"),
                    () -> iterator.hasNext() ? iterator.next() : null, 1, 0));
        }
        try (var metadata = new Metadata(path)) {
            metadata.saveLayout(new Layout(1, 8, 0, runs.stream().mapToLong(Layout.Run::bytes).sum(), 0, 0, runs));
        }
    }

    private static void awaitMaintenance(Path path, IndexStore replacement) throws Exception {
        long deadline = System.nanoTime() + 10_000_000_000L;
        while (TestStores.layout(path).runs().stream().anyMatch(run -> run.level() == 0) && System.nanoTime() < deadline)
            Thread.sleep(10);
        assertTrue("Maintenance must discover durable work without foreground requests", TestStores.layout(path).runs().stream().allMatch(run -> run.level() == 1));
        history(replacement);
    }
}
