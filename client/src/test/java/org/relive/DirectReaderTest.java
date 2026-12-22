package org.relive;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.IOException;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.List;
import java.util.Random;

import static java.nio.file.StandardOpenOption.APPEND;
import static org.junit.Assert.*;

public class DirectReaderTest {
    private static final int CHUNK = 4 << 20;
    @Rule public TemporaryFolder temporary = new TemporaryFolder();

    private DirectReader open(java.nio.file.Path path, CfsIo io) throws IOException {
        try {
            return new DirectReader(path, io);
        } catch (UnsupportedOperationException unsupported) {
            org.junit.Assume.assumeNoException("Filesystem does not support direct reads", unsupported);
            throw unsupported;
        }
    }

    @Test public void aSmallKnownRangeDoesNotReserveTheMaximumChunk() throws IOException {
        var path = temporary.newFile().toPath();
        int block = Math.toIntExact(Files.getFileStore(path).getBlockSize());
        byte[] source = new byte[3 * block];
        new Random(17).nextBytes(source);
        Files.write(path, source);
        var io = new CfsIo();
        var reader = open(path, io);
        try (reader) {
            assertArrayEquals(new byte[0], reader.readRange(0, 0));
            assertEquals(0, reader.retainedBytes());
            assertArrayEquals(Arrays.copyOfRange(source, 3, 11), reader.readRange(3, 11));
            assertEquals(1, io.fileReads().preads());
            assertEquals(block, io.fileReads().bytes());
            assertTrue(reader.retainedBytes() <= 3L * block);
            assertArrayEquals(Arrays.copyOfRange(source, block - 3, block + 1), reader.readRange(block - 3, block + 1));
            int reads = block == CHUNK ? 3 : 2;
            assertEquals(reads, io.fileReads().preads());
            assertEquals(3L * block, io.fileReads().bytes());
            long charge = reader.retainedBytes();
            assertArrayEquals(new byte[0], reader.readRange(1, 1));
            assertEquals(reads + 1, io.fileReads().preads());
            assertEquals(charge, reader.retainedBytes());
        }
        assertEquals(0, reader.retainedBytes());
    }

    @Test public void shortAndMultiChunkReadsPreserveTheExactRangeAndTail() throws IOException {
        var path = temporary.newFile().toPath();
        byte[] source = new byte[2 * CHUNK + 77];
        new Random(23).nextBytes(source);
        Files.write(path, source);
        var io = new CfsIo();
        try (var reader = open(path, io)) {
            int block = reader.block();
            int changes = 0;
            for (int n = 1; n <= 32 && n <= CHUNK / block; n++) {
                long before = reader.retainedBytes();
                assertArrayEquals(Arrays.copyOf(source, n * block), reader.readRange(0, (long) n * block));
                if (before != reader.retainedBytes()) changes++;
            }
            assertTrue("avoid linear direct allocations", changes <= 6);
            long before = io.fileReads().preads();
            assertArrayEquals(Arrays.copyOfRange(source, 17, source.length), reader.readRange(17, source.length + 500L));
            assertEquals(3, io.fileReads().preads() - before);
            assertTrue(reader.retainedBytes() <= CHUNK + 2L * block);
            assertEquals(0, reader.readRange(source.length + 5, source.length + 19).length);
            var tail = reader.readFrom(CHUNK - 15);
            assertEquals(source.length, tail.end());
            assertArrayEquals(Arrays.copyOfRange(source, CHUNK - 15, source.length), tail.bytes());
            assertThrows(IOException.class, () -> reader.readRange(10, 9));
            assertThrows(IOException.class, () -> reader.readRange(0, Long.MAX_VALUE));
        }
    }

    @Test public void aFailedSealStillLimitsTheNextAlignedRefresh() throws IOException {
        var path = temporary.newFile().toPath();
        var a = SegmentFormat.encode(List.of(new SortedRun.Row("01", 1, "aa")));
        var b = SegmentFormat.encode(List.of(new SortedRun.Row("02", 2, null)));
        var c = SegmentFormat.encode(List.of(new SortedRun.Row("03", 3, "cc")));
        Files.write(path, SegmentFormat.MAGIC);
        Files.write(path, a, APPEND);
        long length = Files.size(path) + b.length;
        try (var probe = open(path, new CfsIo())) { assertTrue(probe.block() > 0); }
        try (var view = new SegmentView(path, null, null, false, 15, Runnable::run, new CfsIo(), false)) {
            assertThrows(IOException.class, () -> view.loadThrough(length));
            Files.write(path, b, APPEND);
            Files.write(path, c, APPEND);
            assertEquals(length, Futures.join(view.refresh()).longValue());
            assertEquals(new SortedRun.Row("02", 2, null), view.newest("02", 2, length));
            assertNull(view.newest("03", 3, Long.MAX_VALUE));
        }
    }
}
