package org.relive;

import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.junit.Assert.*;

/**
 * ACTIVE tail reads of segments whose writer is not in this process: a scripted file plays the cached file size, the
 * page cache and the server separately, so stale sizes, torn or stale cached bytes and short reads are reproducible.
 * Same-mount reads use the cached size and page cache; external reads read the server to its end of file.
 */
public class SegmentViewTailTest {
    /** The server's file, the size this host caches, and a page cache that may hold an older or torn copy. */
    private static class Script extends SegmentFile {
        final ByteArrayOutputStream server = new ByteArrayOutputStream();
        long observed;                     // what cachedSize() reports
        byte[] cached;                     // what a cached read sees; null reads through to the server
        Integer shortBy;                   // the next cached read returns this many bytes fewer
        boolean sizes = true;              // whether cached sizes are available, as with the native library
        final List<String> calls = new ArrayList<>();

        Script() {
            super(Path.of("/nonexistent/test.seg"), null, new CfsIo(), 0);
            server.writeBytes(SegmentFormat.MAGIC);
            observed = server.size();
        }

        void append(byte[] bytes) { server.writeBytes(bytes); }
        void observeAll() { observed = server.size(); }

        @Override long cachedSize() { calls.add("length"); return observed; }
        @Override boolean cachedSizeAvailable() { return sizes; }

        @Override boolean exact() { return true; }

        @Override byte[] buffered(long from, long to) {
            calls.add("read " + from + "-" + to);
            byte[] source = cached != null ? cached : server.toByteArray();
            int end = (int) Math.min(to, source.length);
            if (shortBy != null) { end = Math.max((int) from, end - shortBy); shortBy = null; }
            return Arrays.copyOfRange(source, (int) Math.min(from, end), end);
        }

        @Override byte[] uncached(long from, long to) {
            calls.add("uncached " + from + "-" + to);
            cached = null;
            byte[] source = server.toByteArray();
            return Arrays.copyOfRange(source, (int) Math.min(from, source.length), (int) Math.min(to, source.length));
        }

        @Override DirectReader.Tail uncachedToEnd(long from, long limit) {
            calls.add("uncached " + from + "-" + (limit < 0 ? "eof" : String.valueOf(limit)));
            cached = null;
            byte[] source = server.toByteArray();
            int end = limit < 0 ? source.length : (int) Math.min(limit, source.length);
            return new DirectReader.Tail(Arrays.copyOfRange(source, (int) Math.min(from, end), end), Math.max(from, end));
        }

        long reads() { return calls.stream().filter(c -> !c.equals("length")).count(); }
        long uncachedReads() { return calls.stream().filter(c -> c.startsWith("uncached")).count(); }
        String last() { return calls.get(calls.size() - 1); }
        @Override public void close() {}
    }

    private static byte[] record(String key, long ts) {
        return SegmentFormat.encode(List.of(new SortedRun.Row(key, ts, "aa")));
    }

    private static SegmentView view(Script script) { return view(script, false); }

    private static SegmentView view(Script script, boolean sameMount) {
        return new SegmentView(Path.of("/nonexistent/test.seg"), null, sameMount, 200, Runnable::run, true, local -> script);
    }

    private static long refresh(SegmentView view) throws IOException { return Futures.join(view.refresh()); }

    private static boolean has(SegmentView view, String key, long ts, long bound) {
        var row = view.newest(key, ts, bound);
        return row != null && row.ts() == ts;
    }

    private static boolean has(SegmentView view, String key, long ts) { return has(view, key, ts, Long.MAX_VALUE); }

    // ---- Same-mount page-cache reads ----

    @Test public void noGrowthReadsNothing() throws IOException {
        var script = new Script();
        script.append(record("0001", 1));
        script.observeAll();
        var view = view(script, true);
        refresh(view);
        long reads = script.reads();
        refresh(view);
        refresh(view);
        assertEquals("an unchanged size costs only the size query", reads, script.reads());
        assertTrue(has(view, "0001", 1));
    }

    @Test public void completeRecordsAdvanceThePrefixAndOnlyNewBytesAreRead() throws IOException {
        var script = new Script();
        script.append(record("0001", 1));
        script.observeAll();
        var view = view(script, true);
        refresh(view);
        long first = script.server.size();
        script.append(record("0002", 2));
        script.append(record("0003", 3));
        script.observeAll();
        assertEquals(script.server.size(), refresh(view));
        assertEquals("read " + first + "-" + script.server.size(), script.last());
        assertTrue(has(view, "0002", 2) && has(view, "0003", 3));
        assertEquals(0, script.uncachedReads());
    }

    @Test public void bytesAfterTheSampledSizeWaitForALaterQuery() throws IOException {
        var script = new Script();
        script.append(record("0001", 1));
        script.observeAll();
        script.append(record("0002", 2)); // appended after this query observed the size
        var view = view(script, true);
        long bound = refresh(view);
        assertTrue(has(view, "0001", 1, bound));
        assertFalse(has(view, "0002", 2, bound));
        script.observeAll();
        assertTrue(has(view, "0002", 2, refresh(view)));
    }

    @Test public void aPartlyWrittenLastRecordIsRetriedFromItsStart() throws IOException {
        var script = new Script();
        script.append(record("0001", 1));
        long boundary = script.server.size();
        byte[] second = record("0002", 2);
        script.append(second);
        script.observed = boundary + second.length / 2; // the size covers half of the record
        var view = view(script, true);
        assertEquals(boundary, refresh(view));
        assertTrue(has(view, "0001", 1));
        assertFalse(has(view, "0002", 2));
        script.observeAll();
        refresh(view);
        assertEquals("read " + boundary + "-" + script.server.size(), script.last());
        assertTrue(has(view, "0002", 2));
    }

    @Test public void aTornCachedTailAtAnUnchangedSizeIsReadAgainFromTheServer() throws IOException {
        var script = new Script();
        script.append(record("0001", 1));
        long boundary = script.server.size();
        byte[] second = record("0002", 2);
        script.append(second);
        script.observeAll();
        // The page cache holds the second record torn: its length field and half its bytes, the rest zero.
        byte[] torn = script.server.toByteArray();
        Arrays.fill(torn, (int) boundary + second.length / 2, torn.length, (byte) 0);
        script.cached = torn;
        var view = view(script, true);
        refresh(view);
        assertFalse(has(view, "0002", 2));
        // Same observed size; the cache would return the same torn bytes forever.
        refresh(view);
        assertTrue(script.last().startsWith("uncached " + boundary));
        assertTrue(has(view, "0002", 2));
        // Back to cached reads once the tail parsed.
        script.append(record("0003", 3));
        script.observeAll();
        refresh(view);
        assertTrue(script.last().startsWith("read "));
    }

    @Test public void sizesNewerThanCachedPagesDoNotStallTheTail() throws IOException {
        var script = new Script();
        script.append(record("0001", 1));
        script.observeAll();
        var view = view(script, true);
        refresh(view);
        // The cache still holds the file as it was; the size reports the appended length.
        script.cached = script.server.toByteArray();
        script.append(record("0002", 2));
        script.observeAll();
        refresh(view);
        assertFalse("a stale cached copy is a short read", has(view, "0002", 2));
        refresh(view);
        assertTrue(has(view, "0002", 2));
    }

    @Test public void staleSizesOnlyDelayAndNeverRewind() throws IOException {
        var script = new Script();
        script.append(record("0001", 1));
        script.append(record("0002", 2));
        script.observeAll();
        var view = view(script, true);
        long first = refresh(view);
        long reads = script.reads();
        script.observed = SegmentFormat.HEADER_BYTES + record("0001", 1).length; // older than the parsed prefix
        assertEquals(first, refresh(view));
        assertEquals(reads, script.reads());
        assertTrue(has(view, "0001", 1) && has(view, "0002", 2));
    }

    @Test public void aShortReadIsRetriedUncached() throws IOException {
        var script = new Script();
        script.append(record("0001", 1));
        script.append(record("0002", 2));
        script.observeAll();
        script.shortBy = 3;
        var view = view(script, true);
        refresh(view);
        assertTrue(has(view, "0001", 1));
        assertFalse(has(view, "0002", 2));
        refresh(view);
        assertTrue(script.last().startsWith("uncached "));
        assertTrue(has(view, "0002", 2));
    }

    @Test public void anEvictedViewRebuildsFromTheHeader() throws IOException {
        var script = new Script();
        script.append(record("0001", 1));
        script.observeAll();
        refresh(view(script, true));
        var rebuilt = view(script, true); // a later use after eviction opens a new view
        refresh(rebuilt);
        assertEquals("read 0-" + script.server.size(), script.last());
        assertTrue(has(rebuilt, "0001", 1));
    }

    @Test public void corruptionProvenByASuccessorFailsAfterOneServerRead() throws IOException {
        var script = new Script();
        script.append(record("0001", 1));
        byte[] bad = record("0002", 2);
        bad[bad.length - 1] ^= 1; // wrong CRC on the server itself
        script.append(bad);
        script.append(record("0003", 3));
        script.observeAll();
        var view = view(script, true);
        try {
            refresh(view);
            fail("a forced record that never validates is corruption");
        } catch (IOException expected) {
            assertTrue(expected.getMessage().contains("Corrupt segment record"));
        }
        assertEquals(1, script.uncachedReads());
    }

    @Test public void anUnfinishedTornTailIsNeverReportedButKeepsBeingReadFromTheServer() throws IOException {
        var script = new Script();
        script.append(record("0001", 1));
        byte[] torn = record("0002", 2);
        torn[torn.length - 1] ^= 1; // the last record, no successor: its write never finished or its force failed
        script.append(torn);
        script.observeAll();
        var view = view(script, true);
        for (int i = 0; i < 4; i++) refresh(view);
        assertTrue(has(view, "0001", 1));
        assertFalse(has(view, "0002", 2));
        assertEquals("cached and server reads alternate while the tail fails", 2, script.uncachedReads());
    }

    @Test public void sealingTruncatesAnActivePrefixToTheFinalLength() throws IOException {
        var script = new Script();
        script.append(record("0001", 1));
        long finalLength = script.server.size();
        script.append(record("0002", 2)); // complete on the server, but its force failed: outside the final length
        script.observeAll();
        var view = view(script, true);
        refresh(view);
        assertTrue(has(view, "0002", 2));
        view.loadThrough(finalLength);
        assertFalse("a sealed segment ends at its published final length", has(view, "0002", 2));
        assertTrue(has(view, "0001", 1));
        // A query that still holds a layout listing the segment as ACTIVE reads nothing past the final length.
        assertEquals(finalLength, refresh(view));
        assertFalse(has(view, "0002", 2));
    }

    @Test public void anUncachedRetryReadsOnlyUpToTheBoundItsRefreshFixed() throws IOException {
        var script = new Script();
        script.append(record("0001", 1));
        long boundary = script.server.size();
        byte[] second = record("0002", 2);
        script.append(second);
        script.observeAll();
        long bound = script.server.size();
        byte[] torn = script.server.toByteArray();
        Arrays.fill(torn, (int) boundary + second.length / 2, torn.length, (byte) 0);
        script.cached = torn;
        var view = view(script, true);
        assertEquals(boundary, refresh(view));
        // A record appended after the size was observed: the retry that checks the torn bytes must not reach it.
        script.append(record("0003", 3));
        assertEquals(bound, refresh(view));
        assertEquals("uncached " + boundary + "-" + bound, script.last());
        assertTrue(has(view, "0002", 2));
        assertFalse(has(view, "0003", 3));
    }

    @Test public void aRetryProvenBySuccessorStaysWithinTheOneSampledSize() throws IOException {
        var script = new Script();
        script.append(record("0001", 1));
        long boundary = script.server.size();
        byte[] second = record("0002", 2);
        script.append(second);
        script.append(record("0003", 3));
        script.observeAll();
        long bound = script.server.size();
        // The cached copy of the second record has a wrong CRC; the complete third record proves it was forced.
        byte[] copy = script.server.toByteArray();
        copy[(int) boundary + second.length - 1] ^= 1;
        script.cached = copy;
        script.append(record("0004", 4));
        var view = view(script, true);
        assertEquals(bound, refresh(view));
        assertEquals("one size per refresh", 1, script.calls.stream().filter("length"::equals).count());
        assertEquals("uncached " + boundary + "-" + bound, script.last());
        assertTrue(has(view, "0002", 2) && has(view, "0003", 3));
        assertFalse(has(view, "0004", 4));
    }

    @Test public void withoutCachedSizesSameMountReadsUseTheServer() throws IOException {
        var script = new Script();
        script.sizes = false;
        script.append(record("0001", 1));
        var view = view(script, true);
        assertEquals(script.server.size(), refresh(view));
        assertEquals("uncached 0-eof", script.last());
        script.append(record("0002", 2));
        assertEquals(script.server.size(), refresh(view));
        assertTrue(has(view, "0002", 2));
        assertFalse("no size query without the native library", script.calls.contains("length"));
    }

    @Test public void queriesWaitForATailReadStartedAfterTheyArrive() throws Exception {
        for (boolean sameMount : new boolean[]{false, true}) {
            var entered = new java.util.concurrent.CountDownLatch(1);
            var release = new java.util.concurrent.CountDownLatch(1);
            var first = new java.util.concurrent.atomic.AtomicBoolean(true);
            var blocking = new Script() {
                { append(record("0001", 1)); observeAll(); }
                private void block() {
                    if (!first.getAndSet(false)) return;
                    entered.countDown();
                    try { release.await(); } catch (InterruptedException e) { throw new IllegalStateException(e); }
                }
                @Override long cachedSize() {
                    long length = super.cachedSize();
                    block();
                    return length;
                }
                @Override DirectReader.Tail uncachedToEnd(long from, long limit) {
                    var tail = super.uncachedToEnd(from, limit);
                    block();
                    return tail;
                }
            };
            var pool = java.util.concurrent.Executors.newCachedThreadPool();
            try {
                var view = new SegmentView(Path.of("/nonexistent/test.seg"), null, sameMount, 200, pool, true, local -> blocking);
                long early = blocking.server.size();
                var running = view.refresh();
                assertTrue("the first tail read is in progress", entered.await(5, java.util.concurrent.TimeUnit.SECONDS));
                blocking.append(record("0002", 2));
                blocking.observeAll();
                var queued = view.refresh();
                assertNotSame("a query cannot join a read already in progress", running, queued);
                assertSame("queries may share a read that has not started", queued, view.refresh());
                release.countDown();
                assertEquals(early, (long) running.get(5, java.util.concurrent.TimeUnit.SECONDS));
                assertEquals(blocking.server.size(), (long) queued.get(5, java.util.concurrent.TimeUnit.SECONDS));
                assertFalse(has(view, "0002", 2, early));
                assertTrue(has(view, "0002", 2, queued.get()));
            } finally {
                release.countDown();
                pool.shutdownNow();
            }
        }
    }

    private static byte[] record(List<SortedRun.Row> rows) { return SegmentFormat.encode(rows); }

    private static List<String> scan(SegmentView view, Protocol.Scan scan, long bound) throws IOException {
        var out = new ArrayList<String>();
        IndexReads.scan(scan, List.of(view.visible(scan, 9, bound)), entry -> out.add(entry.key() + "@" + entry.ts() + "=" + entry.value()));
        return out;
    }

    @Test public void aFixedBoundKeepsItsVersionsWhileOtherQueriesDecodeNewerOnes() throws IOException {
        var script = new Script();
        script.append(record(List.of(new SortedRun.Row("0001", 1, "a1"), new SortedRun.Row("0002", 1, "b1"),
                new SortedRun.Row("0003", 1, "c1"), new SortedRun.Row("0004", 1, "d1"))));
        script.observeAll();
        var view = view(script, true);
        long early = refresh(view);
        var ascending = new Protocol.Scan("0001", true, "0004", true, false, 0);
        var descending = new Protocol.Scan("0001", true, "0004", true, true, 0);
        var limited = new Protocol.Scan("0001", true, null, false, false, 2);
        var before = List.of(scan(view, ascending, early), scan(view, descending, early), scan(view, limited, early));
        // Another query decodes newer versions of every key into the shared view: updates, a tombstone and a new key.
        script.append(record(List.of(new SortedRun.Row("0001", 2, "a2"), new SortedRun.Row("0002", 2, null),
                new SortedRun.Row("0003", 2, "c2"), new SortedRun.Row("0005", 2, "e2"))));
        script.observeAll();
        long late = refresh(view);
        assertTrue(late > early);
        assertEquals(List.of("0001@1=a1", "0002@1=b1", "0003@1=c1", "0004@1=d1"), before.get(0));
        assertEquals("the early bound sees only its own versions, in every direction and limit",
                before, List.of(scan(view, ascending, early), scan(view, descending, early), scan(view, limited, early)));
        for (var key : List.of("0001", "0002", "0003")) assertEquals(1, view.newest(key, 9, early).ts());
        assertNull(view.newest("0005", 9, early));
        assertEquals(List.of("0001@2=a2", "0003@2=c2", "0004@1=d1"), scan(view, ascending, late));
        assertEquals(List.of("0004@1=d1", "0003@2=c2", "0001@2=a2"), scan(view, descending, late));
        assertEquals(List.of("0001@2=a2", "0003@2=c2"), scan(view, limited, late));
    }

    @Test public void uncachedTailReadsStopAtAKnownFinalLength() throws IOException {
        var script = new Script() {
            @Override byte[] uncachedAlignedRange(long from, long to) {
                calls.add("aligned " + from + "-" + to);
                return uncached(from, to);
            }
            @Override DirectReader.Tail uncachedAlignedToEnd(long from) {
                calls.add("aligned " + from + "-eof");
                return uncachedToEnd(from, -1);
            }
            @Override int alignment() { return 4096; }
        };
        script.append(record("0001", 1));
        long finalLength = script.server.size();
        script.append(record("0002", 2)); // complete on the server, but its force failed
        var view = new SegmentView(Path.of("/nonexistent/test.seg"), null, false, 200, Runnable::run, false, local -> script);
        view.loadThrough(finalLength);
        assertEquals(finalLength, refresh(view));
        assertFalse("a read of the segment as ACTIVE never decodes past its final length", has(view, "0002", 2));
        assertFalse(script.calls.stream().anyMatch(call -> call.startsWith("aligned") && call.endsWith("eof")));
    }

    @Test public void uncachedTailReadsAfterAFailedSealedLoadStillStopAtTheFinalLength() throws IOException {
        var script = new Script() {
            @Override byte[] uncachedAlignedRange(long from, long to) { calls.add("aligned " + from + "-" + to); return uncached(from, to); }
            @Override DirectReader.Tail uncachedAlignedToEnd(long from) { calls.add("aligned " + from + "-eof"); return uncachedToEnd(from, -1); }
            @Override int alignment() { return 4096; }
        };
        script.append(record("0001", 1));
        long finalLength = script.server.size() + record("0002", 2).length;
        var view = new SegmentView(Path.of("/nonexistent/test.seg"), null, false, 50, Runnable::run, false, local -> script);
        // The sealed bytes are not visible yet: the load gives up, knowing the final length.
        assertThrows(IOException.class, () -> view.loadThrough(finalLength));
        assertThrows(IOException.class, () -> refresh(view));
        script.append(record("0002", 2));
        script.append(record("0003", 3)); // after the final length: a write whose force failed
        assertEquals(finalLength, refresh(view));
        assertTrue(has(view, "0002", 2));
        assertFalse(has(view, "0003", 3));
        assertTrue(script.calls.toString(), script.calls.contains("aligned " + (finalLength - record("0002", 2).length) + "-" + finalLength));
        assertFalse(script.calls.toString(), script.calls.stream().anyMatch(call -> call.startsWith("aligned") && call.endsWith("eof")));
    }

    @Test public void aFailedSealedLoadCannotTurnIntoASuccessfulShortRefresh() throws IOException {
        for (boolean sameMount : new boolean[] {false, true}) {
            var script = new Script();
            script.append(record("0001", 1));
            script.observeAll();
            var view = view(script, sameMount);
            long end = refresh(view);
            var suffix = record("0002", 2);
            long seal = end + suffix.length;
            assertThrows(IOException.class, () -> view.loadThrough(seal));
            assertThrows(IOException.class, () -> refresh(view));
            script.append(suffix);
            script.observeAll();
            assertEquals(seal, refresh(view));
            assertTrue(has(view, "0002", 2));
        }
    }

    // ---- External uncached reads ----

    @Test public void externalReadsReadExactlyFromTheDecodedEndToTheServersEnd() throws IOException {
        var script = new Script();
        script.append(record("0001", 1));
        var view = view(script);
        assertEquals(script.server.size(), refresh(view));
        assertEquals("uncached 0-eof", script.last());
        long first = script.server.size();
        script.append(record("0002", 2));
        // The cached size is stale; a fresh read does not use it.
        assertEquals(script.server.size(), refresh(view));
        assertEquals("uncached " + first + "-eof", script.last());
        assertFalse(script.calls.contains("length"));
        assertTrue(has(view, "0002", 2));
        long reads = script.reads();
        assertEquals(script.server.size(), refresh(view));
        assertEquals("an unchanged file costs one read that returns nothing", reads + 1, script.reads());
    }

    @Test public void eachQueryReadsOnlyThePrefixItsReadCovered() throws IOException {
        var script = new Script();
        script.append(record("0001", 1));
        var view = view(script);
        long early = refresh(view);
        script.append(record("0001", 2));
        long late = refresh(view);
        assertTrue(late > early);
        assertEquals(1, view.newest("0001", 9, early).ts());
        assertEquals(2, view.newest("0001", 9, late).ts());
    }

    @Test public void anExternalReadStopsAtAPartialRecordAndResumesFromItsStart() throws IOException {
        var script = new Script();
        script.append(record("0001", 1));
        long boundary = script.server.size();
        byte[] second = record("0002", 2);
        script.append(Arrays.copyOf(second, second.length / 2));
        var view = view(script);
        assertEquals(boundary, refresh(view));
        script.server.reset();
        script.server.writeBytes(SegmentFormat.MAGIC);
        script.append(record("0001", 1));
        script.append(second);
        refresh(view);
        assertEquals("uncached " + boundary + "-eof", script.last());
        assertTrue(has(view, "0002", 2));
    }

    @Test public void externalCorruptionWithASuccessorFailsAfterOneRetry() throws IOException {
        var script = new Script();
        script.append(record("0001", 1));
        byte[] bad = record("0002", 2);
        bad[bad.length - 1] ^= 1;
        script.append(bad);
        script.append(record("0003", 3));
        var view = view(script);
        try {
            refresh(view);
            fail("a forced record that never validates is corruption");
        } catch (IOException expected) {
            assertTrue(expected.getMessage().contains("Corrupt segment record"));
        }
        assertEquals(2, script.uncachedReads());
    }

    @Test public void anExternalTornTailWithoutASuccessorIsNotAnError() throws IOException {
        var script = new Script();
        script.append(record("0001", 1));
        long boundary = script.server.size();
        byte[] torn = record("0002", 2);
        torn[torn.length - 1] ^= 1;
        script.append(torn);
        var view = view(script);
        assertEquals(boundary, refresh(view));
        assertEquals(boundary, refresh(view));
        assertFalse(has(view, "0002", 2));
    }

}
