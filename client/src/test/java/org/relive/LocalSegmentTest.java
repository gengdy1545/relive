package org.relive;

import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;

import static java.nio.file.StandardOpenOption.WRITE;
import static org.junit.Assert.*;

/**
 * Reads of segments written by a writer in this process: the end they read is the writer's durable end, published after
 * each successful force and before the write returns, never the file's size.
 */
public class LocalSegmentTest {
    @Rule public TemporaryFolder temporary = new TemporaryFolder(Path.of("build").toFile().isDirectory()
            ? Path.of("build").toFile() : null);
    private final ClientMetrics metrics = new ClientMetrics();
    private final UUID storage = UUID.randomUUID();
    private Path directory;
    private UUID id;
    private SegmentWriter writer;

    @Before public void initialize() throws IOException {
        directory = temporary.newFolder().toPath();
        id = UUID.randomUUID();
        writer = SegmentWriter.create(directory, id, new SegmentWriter.Registration(storage, "index", "s0", "client-test"));
    }

    @After public void close() throws IOException {
        writer.close();
        LocalSegments.forget(storage, id);
    }

    private Path path() { return SegmentWriter.path(directory, id); }

    private SegmentView view() {
        return new SegmentView(path(), storage, id, false, 200, IoExecutor.POOL, new CfsIo(), true);
    }

    private static byte[] record(String key, long ts) { return SegmentFormat.encode(List.of(new SortedRun.Row(key, ts, "aa"))); }

    private void append(String key, long ts) throws IOException {
        writer.append(record(key, ts), 1, ts, ts, key, key, metrics);
    }

    private static long refresh(SegmentView view) throws IOException { return Futures.join(view.refresh()); }

    private LocalSegments.Handle handle() { return LocalSegments.find(storage, id, path()); }

    private void writeRaw(long position, byte[] bytes) throws IOException {
        try (var channel = FileChannel.open(path(), WRITE)) {
            channel.write(ByteBuffer.wrap(bytes), position);
            channel.force(true);
        }
    }

    @Test public void theDurableEndAdvancesAfterTheForceAndBeforeTheWriteReturns() throws IOException {
        var during = new AtomicLong(-1);
        ForceChannel.beforeForce(writer, () -> during.set(handle().durable()));
        long before = handle().durable();
        append("0001", 1);
        assertEquals("not advanced while the record was unforced", before, during.get());
        assertEquals(before + record("0001", 1).length, handle().durable());
        assertEquals(writer.durable(), handle().durable());
        var view = view();
        long local = ProcessMetrics.tailLocal.sum();
        assertEquals(writer.durable(), refresh(view));
        assertEquals(local + 1, ProcessMetrics.tailLocal.sum());
        assertEquals(1, view.newest("0001", 9).ts());
    }

    @Test public void aFailedForceNeverAdvancesTheDurableEndAndItsBytesStayInvisible() throws IOException {
        append("0001", 1);
        long durable = handle().durable();
        ForceChannel.beforeForce(writer, () -> { throw new IOException("injected force failure"); });
        try {
            append("0002", 2);
            fail("the force failed");
        } catch (IOException expected) {
            assertEquals("injected force failure", expected.getMessage());
        }
        // The record's bytes are complete in the file, past the durable end.
        assertTrue(java.nio.file.Files.size(path()) > durable);
        assertEquals(durable, handle().durable());
        assertEquals(LocalSegments.State.RETIRED, handle().state());
        assertEquals("only the forced record contributes rows", 1, writer.rows());
        var view = view();
        assertEquals(durable, refresh(view));
        assertNull("a record whose force failed is never read", view.newest("0002", 9));
        try {
            append("0003", 3);
            fail("a failed writer accepts nothing more");
        } catch (IOException expected) {
            assertTrue(expected.getMessage().contains("failed"));
        }
        // Sealed at the last durable length, the segment keeps the same rows.
        view.loadThrough(durable);
        assertNull(view.newest("0002", 9));
        assertEquals(1, view.newest("0001", 9).ts());
    }

    @Test public void aPreviouslyEmptyPreparedViewReadsTheFirstAcknowledgedRecord() throws IOException {
        var view = view();
        assertEquals(LocalSegments.State.PREPARED, handle().state());
        long empty = refresh(view);
        assertEquals(SegmentFormat.HEADER_BYTES, empty);
        assertNull(view.newest("0001", 9));
        writer.activated();
        append("0001", 1);
        long written = refresh(view);
        assertTrue(written > empty);
        assertEquals(1, view.newest("0001", 9, written).ts());
        assertNull("the earlier query retains its empty bound", view.newest("0001", 9, empty));
    }

    @Test public void bytesAfterTheDurableEndAreNotRead() throws IOException {
        append("0001", 1);
        long durable = handle().durable();
        writeRaw(durable, record("0002", 2)); // complete, but no writer reported it
        var view = view();
        assertEquals(durable, refresh(view));
        assertNull(view.newest("0002", 9));
        assertEquals(durable, view.decoded());
    }

    @Test public void corruptionWithinTheDurableEndIsReportedWithoutASuccessor() throws IOException {
        append("0001", 1);
        append("0002", 2);
        long durable = handle().durable();
        var bytes = record("0002", 2);
        bytes[bytes.length - 1] ^= 1;
        writeRaw(durable - bytes.length, bytes); // the last durable record, damaged in place
        try {
            refresh(view());
            fail("a durable record that fails twice is corruption");
        } catch (IOException expected) {
            assertTrue(expected.getMessage().contains("Corrupt segment record"));
        }
    }

    @Test public void aFileShorterThanItsDurableEndFails() throws IOException {
        append("0001", 1);
        append("0002", 2);
        try (var channel = FileChannel.open(path(), WRITE)) { channel.truncate(handle().durable() - 3); }
        try {
            refresh(view());
            fail("a durable record cannot be missing");
        } catch (IOException expected) {
            assertTrue(expected.getMessage(), expected.getMessage().contains("shorter than its durable end"));
        }
    }

    @Test public void eachQueryKeepsTheBoundItSampled() throws IOException {
        append("0001", 1);
        var view = view();
        long early = refresh(view);
        append("0001", 2);
        long late = refresh(view);
        assertEquals(1, view.newest("0001", 9, early).ts());
        assertEquals(2, view.newest("0001", 9, late).ts());
        assertEquals("only the new record was read", late, view.decoded());
    }

    @Test public void anEvictedViewRebuildsFromTheHeaderToTheDurableEnd() throws IOException {
        append("0001", 1);
        append("0002", 2);
        refresh(view());
        var rebuilt = view();
        rebuilt.rebuilding();
        assertEquals(handle().durable(), refresh(rebuilt));
        assertEquals(2, rebuilt.newest("0002", 9).ts());
    }

    @Test public void aClosedWriterKeepsItsFinalEndForReadersOfOlderLayouts() throws IOException {
        append("0001", 1);
        long durable = handle().durable();
        var view = view();
        writer.close();
        assertEquals(LocalSegments.State.CLOSED, handle().state());
        // The shared read descriptor outlives the writer: the last records are read without an OPEN in the query.
        assertNotNull(handle().readChannel());
        long fallbacks = ProcessMetrics.sharedChannelFallbacks.sum();
        assertEquals(durable, refresh(view));
        assertEquals(1, view.newest("0001", 9).ts());
        assertEquals(fallbacks, ProcessMetrics.sharedChannelFallbacks.sum());
    }

    @Test public void anUnknownWriterUsesTheUncachedProtocolNotAnEmptySegment() throws IOException {
        append("0001", 1);
        LocalSegments.forget(storage, id);
        var view = view();
        long uncached = ProcessMetrics.tailDirectExact.sum() + ProcessMetrics.tailDirectAligned.sum();
        assertEquals(java.nio.file.Files.size(path()), refresh(view));
        assertEquals(uncached + 1, ProcessMetrics.tailDirectExact.sum() + ProcessMetrics.tailDirectAligned.sum());
        assertEquals(1, view.newest("0001", 9).ts());
    }

    @Test public void handlesAreBoundToStorageSegmentAndPath() throws IOException {
        assertNotNull(handle());
        assertNull(LocalSegments.find(UUID.randomUUID(), id, path()));
        assertNull(LocalSegments.find(storage, UUID.randomUUID(), path()));
        assertNull(LocalSegments.find(storage, id, directory.resolve("other.seg")));
        assertEquals("index", handle().index);
        assertEquals("s0", handle().shard);
        assertEquals(LocalSegments.State.PREPARED, handle().state());
        writer.activated();
        assertEquals(LocalSegments.State.ACTIVE, handle().state());
        try {
            LocalSegments.register(storage, id, "index", "s0", "client-test", path(), SegmentFormat.HEADER_BYTES);
            fail("a segment has one writer in a process");
        } catch (IllegalStateException expected) { /* ok */ }
    }

    @Test public void aRetiredHandleCannotGrow() {
        handle().retire();
        try {
            handle().advance(handle().durable() + 1);
            fail("a retired end is final");
        } catch (IllegalStateException expected) { /* ok */ }
    }

    @Test public void sealingAtTheDurableEndKeepsALocalViewExact() throws IOException {
        append("0001", 1);
        var view = view();
        refresh(view);
        long durable = handle().durable();
        view.loadThrough(durable);
        assertEquals(ReadCache.Kind.SEALED_SEGMENT, view.kind());
        assertEquals(durable, refresh(view));
        try {
            view.loadThrough(durable + 1);
            fail("one segment has one final length");
        } catch (IOException expected) { /* ok */ }
    }

    @Test public void onlyTheNewestClosedWritersKeepTheirReadDescriptors() throws IOException {
        var ids = new java.util.ArrayList<UUID>();
        try {
            append("0001", 1);
            for (int i = 0; i <= LocalSegments.RETAINED_OPEN; i++) {
                var id = UUID.randomUUID();
                ids.add(id);
                try (var other = SegmentWriter.create(directory, id, new SegmentWriter.Registration(storage, "index", "s0", "client-test"))) {
                    other.append(record("0002", 2), 1, 2, 2, "0002", "0002", metrics);
                }
            }
            var path = (java.util.function.Function<UUID, Path>) id -> SegmentWriter.path(directory, id);
            assertNull("the oldest closed writer gave up its descriptor", LocalSegments.find(storage, ids.get(0), path.apply(ids.get(0))).readChannel());
            assertNotNull(LocalSegments.find(storage, ids.get(1), path.apply(ids.get(1))).readChannel());
            assertNotNull(LocalSegments.find(storage, ids.get(2), path.apply(ids.get(2))).readChannel());
            assertNotNull("an open writer keeps its descriptor", handle().readChannel());
            // A reader of the oldest still reads its final end, through a descriptor of its own, and is counted.
            long fallbacks = ProcessMetrics.sharedChannelFallbacks.sum();
            var view = new SegmentView(path.apply(ids.get(0)), storage, ids.get(0), false, 200, IoExecutor.POOL, new CfsIo(), true);
            refresh(view);
            assertEquals(2, view.newest("0002", 9).ts());
            assertEquals(fallbacks + 1, ProcessMetrics.sharedChannelFallbacks.sum());
            view.close();
        } finally {
            for (var id : ids) LocalSegments.forget(storage, id);
        }
    }
}
