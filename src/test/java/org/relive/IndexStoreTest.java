package org.relive;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.relive.Protocol.*;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import static org.junit.Assert.*;
import static org.relive.TestStores.collect;
import static org.relive.TestStores.writeAndWait;

public class IndexStoreTest {
    @Rule public TemporaryFolder temporary = new TemporaryFolder();
    static Mutation put(String key, long ts, String value) { return new Mutation(key, ts, value); }
    static Mutation delete(String key, long ts) { return new Mutation(key, ts, null); }
    static Write write(Mutation... rows) { return new Write(List.of(rows)); }
    static Scan all() { return new Scan(null, false, null, false, false, 0); }
    static Scan point(String key) { return new Scan(key, true, key, true, false, 1); }
    static Read read(long ts, Scan... scans) { return new Read(ts, List.of(scans)); }

    @Test public void callerTimestampsSurviveOutOfOrderArrivalAndReopen() throws Exception {
        var path = temporary.newFolder().toPath();
        try (var writer = TestStores.open(path); var reader = TestStores.open(path)) {
            writeAndWait(writer, write(put("1001", 40, "cc"), put("2001", 0, "ff")));
            writeAndWait(writer, write(put("1001", 10, "aa")));
            writeAndWait(writer, write(delete("1001", 30)));
            writeAndWait(writer, write(put("1001", 20, "bb")));
            assertTrue(collect(reader, read(0, point("1001"))).scans().get(0).isEmpty());
            assertEquals(List.of(new Entry("2001", 0, "ff")), collect(reader, read(0, point("2001"))).scans().get(0));
            assertEquals(List.of(new Entry("1001", 20, "bb")), collect(reader, read(25, point("1001"))).scans().get(0));
            assertTrue(collect(reader, read(35, point("1001"))).scans().get(0).isEmpty());
            assertEquals(List.of(new Entry("1001", 40, "cc")), collect(reader, read(40, point("1001"))).scans().get(0));
            writeAndWait(writer, write(put("1001", Long.MAX_VALUE, "dd")));
            assertEquals("cc", collect(reader, read(Long.MAX_VALUE - 1, point("1001"))).scans().get(0).get(0).value());
        }
        try (var reopened = TestStores.open(path)) {
            assertEquals(List.of(new Entry("1001", Long.MAX_VALUE, "dd")),
                    collect(reopened, read(Long.MAX_VALUE, point("1001"))).scans().get(0));
            assertEquals("bb", collect(reopened, read(25, point("1001"))).scans().get(0).get(0).value());
        }
    }

    @Test public void rangeBoundsDirectionLimitAndEmptyValues() throws Exception {
        try (var store = TestStores.open(temporary.newFolder().toPath())) {
            writeAndWait(store, write(put("00", 0, ""), put("01", 0, "01"), put("0100", 0, "02"), put("ff", 0, "03")));
            assertEquals("", collect(store, read(0, point("00"))).scans().get(0).get(0).value());
            assertEquals(List.of(new Entry("0100", 0, "02"), new Entry("01", 0, "01")),
                    collect(store, read(0, new Scan("00", false, "ff", false, true, 2))).scans().get(0));
            for (boolean reverse : List.of(false, true)) for (boolean inclusive : List.of(false, true))
                assertTrue(collect(store, read(0, new Scan("01", false, "01", inclusive, reverse, 10))).scans().get(0).isEmpty());
            writeAndWait(store, write(delete("01", 1)));
            assertEquals(List.of(new Entry("00", 0, ""), new Entry("0100", 0, "02")),
                    collect(store, read(1, new Scan(null, false, null, false, false, 2))).scans().get(0));
        }
    }

    @Test public void identicalVersionsAreIdempotentAndConflictsDoNotPartiallyAppend() throws Exception {
        var path = temporary.newFolder().toPath();
        try (var store = TestStores.open(path)) {
            var original = write(put("01", 10, "aa"));
            writeAndWait(store, original);
            long size = Files.size(path.resolve("journal"));
            writeAndWait(store, original);
            assertEquals(size, Files.size(path.resolve("journal")));
            assertThrows(IndexStore.Conflict.class, () -> writeAndWait(store, write(put("02", 20, "bb"), put("01", 10, "cc"))));
            assertThrows(IndexStore.Conflict.class, () -> writeAndWait(store, write(put("03", 20, "bb"), delete("03", 20))));
            assertEquals(size, Files.size(path.resolve("journal")));
            assertEquals(List.of(new Entry("01", 10, "aa")), collect(store, read(100, all())).scans().get(0));
        }
    }

    @Test public void independentPublishersAcceptDifferentKeysWithoutAParentChain() throws Exception {
        var path = temporary.newFolder().toPath();
        var pool = Executors.newFixedThreadPool(2);
        try (var first = TestStores.open(path); var second = TestStores.open(path)) {
            var gate = new CountDownLatch(1);
            var a = pool.submit(() -> { gate.await(); return writeAndWait(first, write(put("01", 50, "aa"))); });
            var b = pool.submit(() -> { gate.await(); return writeAndWait(second, write(put("02", 5, "bb"))); });
            gate.countDown();
            assertEquals(1, a.get(10, TimeUnit.SECONDS).rows());
            assertEquals(1, b.get(10, TimeUnit.SECONDS).rows());
            assertEquals(collect(first, read(50, all())), collect(second, read(50, all())));
            assertEquals(2, collect(second, read(50, all())).scans().get(0).size());
        } finally { pool.shutdownNow(); }
    }

    @Test public void incompleteAndCorruptFramesFailClosedWithoutRepair() throws Exception {
        for (boolean corrupt : List.of(false, true)) {
            var path = temporary.newFolder().toPath();
            try (var store = TestStores.open(path)) {
                writeAndWait(store, write(put("01", 10, "aa")));
            }
            var journal = path.resolve("journal");
            byte[] bytes = Files.readAllBytes(journal);
            if (corrupt) bytes[bytes.length - 10] ^= 1;
            else bytes = Arrays.copyOf(bytes, bytes.length - 1);
            Files.write(journal, bytes);
            assertThrows(IOException.class, () -> TestStores.open(path));
            assertArrayEquals(bytes, Files.readAllBytes(journal));
        }
    }

    @Test public void unpublishedTailIsRemovedWithoutPoisoningAlreadyOpenReader() throws Exception {
        var path = temporary.newFolder().toPath();
        try (var store = TestStores.open(path)) {
            writeAndWait(store, write(put("01", 10, "aa")));
            long published = Files.size(path.resolve("journal"));
            Files.write(path.resolve("journal"), new byte[]{0, 0}, java.nio.file.StandardOpenOption.APPEND);
            assertEquals(List.of(new Entry("01", 10, "aa")), collect(store, read(10, all())).scans().get(0));
            assertEquals(published, Files.size(path.resolve("journal")));
            writeAndWait(store, write(put("02", 20, "bb")));
            assertEquals(2, collect(store, read(20, all())).scans().get(0).size());
        }
    }

    @Test public void readerWaitsForCompleteJournalFrameWhilePublisherHoldsLock() throws Exception {
        var donor = temporary.newFolder().toPath();
        try (var store = TestStores.open(donor)) {
            writeAndWait(store, write(put("1001", 10, "aa"), put("2001", 10, "01")));
        }
        byte[] complete = Files.readAllBytes(donor.resolve("journal"));
        var path = temporary.newFolder().toPath();
        var pool = Executors.newSingleThreadExecutor();
        try (var reader = TestStores.open(path);
             var lockFile = FileChannel.open(path.resolve("publish.lock"), java.nio.file.StandardOpenOption.WRITE);
             var journal = FileChannel.open(path.resolve("journal"), java.nio.file.StandardOpenOption.WRITE)) {
            java.util.concurrent.Future<TestStores.Results> result;
            try (var lock = lockFile.lock()) {
                int split = complete.length / 2;
                journal.position(8);
                ByteBuffer first = ByteBuffer.wrap(complete, 8, split - 8);
                while (first.hasRemaining()) journal.write(first);
                var started = new CountDownLatch(1);
                result = pool.submit(() -> {
                    started.countDown();
                    return collect(reader, read(10, point("1001"), point("2001")));
                });
                assertTrue(started.await(1, TimeUnit.SECONDS));
                assertThrows(TimeoutException.class, () -> result.get(100, TimeUnit.MILLISECONDS));
                ByteBuffer rest = ByteBuffer.wrap(complete, split, complete.length - split);
                while (rest.hasRemaining()) journal.write(rest);
                journal.force(true);
                try (var metadata = new Metadata(path)) { metadata.saveJournalEnd(complete.length); }
            }
            var visible = result.get(5, TimeUnit.SECONDS);
            assertEquals(10, visible.ts());
            assertEquals(List.of(new Entry("1001", 10, "aa")), visible.scans().get(0));
            assertEquals(List.of(new Entry("2001", 10, "01")), visible.scans().get(1));
        } finally {
            pool.shutdownNow();
        }
    }


    @Test public void requestValidationPrecedesAnyAppend() throws Exception {
        assertThrows(IllegalArgumentException.class, () -> put("0", 0, "aa"));
        assertThrows(IllegalArgumentException.class, () -> put("FF", 0, "aa"));
        assertThrows(IllegalArgumentException.class, () -> put("01", -1, "aa"));
        assertThrows(IllegalArgumentException.class, () -> new Scan("ff", true, "00", true, false, 1));
        assertThrows(IllegalArgumentException.class, () -> read(-1, all()));
        var path = temporary.newFolder().toPath();
        try (var store = TestStores.open(path)) {
            var rows = new ArrayList<Mutation>();
            for (int i = 0; i < 65; i++) rows.add(put(String.format("%04x", i), 0, "aa".repeat(65536)));
            assertThrows(IllegalArgumentException.class, () -> writeAndWait(store, new Write(rows)));
            assertEquals(8, Files.size(path.resolve("journal")));
        }
    }

    @Test public void bindingRemainsAStoreGuardAndOldJournalIsRejected() throws Exception {
        var path = temporary.newFolder().toPath();
        try (var a = TestStores.open(path); var b = TestStores.open(path)) {
            assertEquals(a.bind(new Binding("input-a")).identity(), b.bind(new Binding("input-a")).identity());
            assertThrows(IndexStore.Conflict.class, () -> b.bind(new Binding("input-b")));
        }
        try (var reopened = TestStores.open(path)) { reopened.bind(new Binding("input-a")); }
        var old = temporary.newFolder().toPath();
        Files.writeString(old.resolve("journal"), "RELIVE\r\n");
        assertThrows(IOException.class, () -> TestStores.open(old));
        assertEquals("RELIVE\r\n", Files.readString(old.resolve("journal")));
    }

    @Test public void reopeningWithAnotherObjectPrefixRejectsTheStateWithoutChangingIt() throws Exception {
        var path = temporary.newFolder().toPath();
        try (var store = TestStores.open(path)) { writeAndWait(store, write(put("01", 10, "aa"))); }
        byte[] journal = Files.readAllBytes(path.resolve("journal"));
        var other = new ObjectStorage(TestStores.client(TestStores.endpoint()), "relive-tests", "another-prefix", "another-storage", "s3");
        assertThrows(IOException.class, () -> new IndexStore(path, 4L << 20, other));
        assertArrayEquals(journal, Files.readAllBytes(path.resolve("journal")));
        try (var reopened = TestStores.open(path)) {
            assertEquals(List.of(new Entry("01", 10, "aa")), collect(reopened, read(10, all())).scans().get(0));
        }
    }
}
