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
 * Observed reads use the cached size and page cache; fresh reads read the server to its end of file.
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

        /** Without cached sizes, a buffered read ends where the page cache's copy ends: the cached bytes, else observed. */
        @Override byte[] bufferedToEnd(long from, long limit) {
            calls.add("buffered " + from + "-" + (limit < 0 ? "eof" : String.valueOf(limit)));
            byte[] source = cached != null ? cached : Arrays.copyOf(server.toByteArray(), (int) Math.min(observed, server.size()));
            int end = limit < 0 ? source.length : (int) Math.min(limit, source.length);
            return Arrays.copyOfRange(source, (int) Math.min(from, end), end);
        }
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

    private static long observed(SegmentView view) throws IOException { return Futures.join(view.refresh(SegmentView.Mode.OBSERVED)); }
    private static long fresh(SegmentView view) throws IOException { return Futures.join(view.refresh(SegmentView.Mode.FRESH)); }

    private static boolean has(SegmentView view, String key, long ts, long bound) {
        var row = view.newest(key, ts, bound);
        return row != null && row.ts() == ts;
    }

    private static boolean has(SegmentView view, String key, long ts) { return has(view, key, ts, Long.MAX_VALUE); }

    // ---- Observed reads ----

    @Test public void noGrowthReadsNothing() throws IOException {
        var script = new Script();
        script.append(record("0001", 1));
        script.observeAll();
        var view = view(script);
        observed(view);
        long reads = script.reads();
        observed(view);
        observed(view);
        assertEquals("an unchanged size costs only the size query", reads, script.reads());
        assertTrue(has(view, "0001", 1));
    }

    @Test public void completeRecordsAdvanceThePrefixAndOnlyNewBytesAreRead() throws IOException {
        var script = new Script();
        script.append(record("0001", 1));
        script.observeAll();
        var view = view(script);
        observed(view);
        long first = script.server.size();
        script.append(record("0002", 2));
        script.append(record("0003", 3));
        script.observeAll();
        assertEquals(script.server.size(), observed(view));
        assertEquals("read " + first + "-" + script.server.size(), script.last());
        assertTrue(has(view, "0002", 2) && has(view, "0003", 3));
        assertTrue(view.loadedThrough(script.server.size()));
    }

    @Test public void bytesAfterTheObservedSizeWaitForALaterQuery() throws IOException {
        var script = new Script();
        script.append(record("0001", 1));
        script.observeAll();
        script.append(record("0002", 2)); // appended after this query observed the size
        var view = view(script);
        long bound = observed(view);
        assertTrue(has(view, "0001", 1, bound));
        assertFalse(has(view, "0002", 2, bound));
        script.observeAll();
        assertTrue(has(view, "0002", 2, observed(view)));
    }

    @Test public void aPartlyObservedLastRecordIsRetriedFromItsStart() throws IOException {
        var script = new Script();
        script.append(record("0001", 1));
        long boundary = script.server.size();
        byte[] second = record("0002", 2);
        script.append(second);
        script.observed = boundary + second.length / 2; // the size covers half of the record
        var view = view(script);
        assertEquals(boundary, observed(view));
        assertTrue(has(view, "0001", 1));
        assertFalse(has(view, "0002", 2));
        script.observeAll();
        observed(view);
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
        var view = view(script);
        observed(view);
        assertFalse(has(view, "0002", 2));
        // Same observed size; the cache would return the same torn bytes forever.
        observed(view);
        assertTrue(script.last().startsWith("uncached " + boundary));
        assertTrue(has(view, "0002", 2));
        // Back to cached reads once the tail parsed.
        script.append(record("0003", 3));
        script.observeAll();
        observed(view);
        assertTrue(script.last().startsWith("read "));
    }

    @Test public void sizesNewerThanCachedPagesDoNotStallTheTail() throws IOException {
        var script = new Script();
        script.append(record("0001", 1));
        script.observeAll();
        var view = view(script);
        observed(view);
        // The cache still holds the file as it was; the size reports the appended length.
        script.cached = script.server.toByteArray();
        script.append(record("0002", 2));
        script.observeAll();
        observed(view);
        assertFalse("a stale cached copy is a short read", has(view, "0002", 2));
        observed(view);
        assertTrue(has(view, "0002", 2));
    }

    @Test public void staleSizesOnlyDelayAndNeverRewind() throws IOException {
        var script = new Script();
        script.append(record("0001", 1));
        script.append(record("0002", 2));
        script.observeAll();
        var view = view(script);
        long first = observed(view);
        long reads = script.reads();
        script.observed = SegmentFormat.HEADER_BYTES + record("0001", 1).length; // older than the parsed prefix
        assertEquals(first, observed(view));
        assertEquals(reads, script.reads());
        assertTrue(has(view, "0001", 1) && has(view, "0002", 2));
    }

    @Test public void aShortReadIsRetriedUncached() throws IOException {
        var script = new Script();
        script.append(record("0001", 1));
        script.append(record("0002", 2));
        script.observeAll();
        script.shortBy = 3;
        var view = view(script);
        observed(view);
        assertTrue(has(view, "0001", 1));
        assertFalse(has(view, "0002", 2));
        observed(view);
        assertTrue(script.last().startsWith("uncached "));
        assertTrue(has(view, "0002", 2));
    }

    @Test public void anEvictedViewRebuildsFromTheHeader() throws IOException {
        var script = new Script();
        script.append(record("0001", 1));
        script.observeAll();
        observed(view(script));
        var rebuilt = view(script); // a later use after eviction opens a new view
        observed(rebuilt);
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
        var view = view(script);
        try {
            observed(view);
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
        var view = view(script);
        for (int i = 0; i < 4; i++) observed(view);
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
        var view = view(script);
        observed(view);
        assertTrue(has(view, "0002", 2));
        view.loadThrough(finalLength);
        assertFalse("a sealed segment ends at its published final length", has(view, "0002", 2));
        assertTrue(has(view, "0001", 1));
        // A query that still holds a layout listing the segment as ACTIVE reads nothing past the final length.
        assertEquals(finalLength, observed(view));
        assertEquals(finalLength, fresh(view));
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
        var view = view(script);
        assertEquals(boundary, observed(view));
        // A record appended after the size was observed: the retry that checks the torn bytes must not reach it.
        script.append(record("0003", 3));
        assertEquals(bound, observed(view));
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
        var view = view(script);
        assertEquals(bound, observed(view));
        assertEquals("one size per refresh", 1, script.calls.stream().filter("length"::equals).count());
        assertEquals("uncached " + boundary + "-" + bound, script.last());
        assertTrue(has(view, "0002", 2) && has(view, "0003", 3));
        assertFalse(has(view, "0004", 4));
    }

    @Test public void withoutCachedSizesTheBoundIsTheEndOfABufferedRead() throws IOException {
        var script = new Script();
        script.sizes = false;
        script.append(record("0001", 1));
        script.observeAll();
        var view = view(script);
        long first = observed(view);
        assertEquals(script.server.size(), first);
        assertEquals("buffered 0-eof", script.last());
        // The page cache does not show the appended record yet.
        script.append(record("0002", 2));
        assertEquals(first, observed(view));
        assertFalse(has(view, "0002", 2));
        script.observeAll();
        assertEquals(script.server.size(), observed(view));
        assertEquals("buffered " + first + "-eof", script.last());
        assertTrue(has(view, "0002", 2));
        assertFalse("no size query without the native library", script.calls.contains("length"));
    }

    @Test public void withoutCachedSizesATornTailIsRetriedUncachedWithinTheEndThatFailed() throws IOException {
        var script = new Script();
        script.sizes = false;
        script.append(record("0001", 1));
        long boundary = script.server.size();
        byte[] second = record("0002", 2);
        script.append(second);
        script.observeAll();
        long end = script.server.size();
        byte[] torn = script.server.toByteArray();
        Arrays.fill(torn, (int) boundary + second.length / 2, torn.length, (byte) 0);
        script.cached = torn;
        var view = view(script);
        assertEquals(boundary, observed(view));
        script.append(record("0003", 3));
        // The same length; the page cache would return the same torn bytes forever.
        assertEquals(end, observed(view));
        assertEquals("uncached " + boundary + "-" + end, script.last());
        assertTrue(has(view, "0002", 2));
        assertFalse(has(view, "0003", 3));
        script.observeAll();
        observed(view);
        assertEquals("buffered " + end + "-eof", script.last());
        assertTrue(has(view, "0003", 3));
    }

    @Test public void observedRefreshesJoinARunningReadAndFreshOnesWaitForALaterOne() throws Exception {
        var entered = new java.util.concurrent.CountDownLatch(1);
        var release = new java.util.concurrent.CountDownLatch(1);
        var blocking = new Script() {
            { append(record("0001", 1)); observeAll(); }
            private void block() {
                entered.countDown();
                try { release.await(); } catch (InterruptedException e) { throw new IllegalStateException(e); }
            }
            @Override long cachedSize() { block(); return super.cachedSize(); }
            @Override DirectReader.Tail uncachedToEnd(long from, long limit) { block(); return super.uncachedToEnd(from, limit); }
        };
        var pool = java.util.concurrent.Executors.newCachedThreadPool();
        try {
            var view = new SegmentView(Path.of("/nonexistent/test.seg"), null, false, 200, pool, true, local -> blocking);
            long joined = ProcessMetrics.tailJoined.sum();
            var observing = view.refresh(SegmentView.Mode.OBSERVED);
            assertTrue("the observed read is in progress", entered.await(5, java.util.concurrent.TimeUnit.SECONDS));
            // A fresh read starts now and waits behind the view's monitor; another fresh refresh queues behind it.
            var freshening = view.refresh(SegmentView.Mode.FRESH);
            assertSame("an observed refresh takes the read in progress", observing, view.refresh(SegmentView.Mode.OBSERVED));
            assertEquals(joined + 1, ProcessMetrics.tailJoined.sum());
            var queued = view.refresh(SegmentView.Mode.FRESH);
            assertNotSame("a fresh refresh waits for a read that starts after it", freshening, queued);
            release.countDown();
            assertEquals(blocking.server.size(), (long) observing.get(5, java.util.concurrent.TimeUnit.SECONDS));
            freshening.get(5, java.util.concurrent.TimeUnit.SECONDS);
            queued.get(5, java.util.concurrent.TimeUnit.SECONDS);
        } finally {
            release.countDown();
            pool.shutdownNow();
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
        var view = view(script);
        long early = observed(view);
        var ascending = new Protocol.Scan("0001", true, "0004", true, false, 0);
        var descending = new Protocol.Scan("0001", true, "0004", true, true, 0);
        var limited = new Protocol.Scan("0001", true, null, false, false, 2);
        var before = List.of(scan(view, ascending, early), scan(view, descending, early), scan(view, limited, early));
        // Another query decodes newer versions of every key into the shared view: updates, a tombstone and a new key.
        script.append(record(List.of(new SortedRun.Row("0001", 2, "a2"), new SortedRun.Row("0002", 2, null),
                new SortedRun.Row("0003", 2, "c2"), new SortedRun.Row("0005", 2, "e2"))));
        script.observeAll();
        long late = observed(view);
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
        assertEquals(finalLength, fresh(view));
        assertEquals(finalLength, observed(view));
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
        script.append(record("0002", 2));
        script.append(record("0003", 3)); // after the final length: a write whose force failed
        assertEquals(finalLength, fresh(view));
        assertTrue(has(view, "0002", 2));
        assertFalse(has(view, "0003", 3));
        assertTrue(script.calls.toString(), script.calls.contains("aligned " + (finalLength - record("0002", 2).length) + "-" + finalLength));
        assertFalse(script.calls.toString(), script.calls.stream().anyMatch(call -> call.startsWith("aligned") && call.endsWith("eof")));
    }

    // ---- Fresh reads ----

    @Test public void freshReadsReadExactlyFromTheDecodedEndToTheServersEnd() throws IOException {
        var script = new Script();
        script.append(record("0001", 1));
        var view = view(script);
        assertEquals(script.server.size(), fresh(view));
        assertEquals("uncached 0-eof", script.last());
        long first = script.server.size();
        script.append(record("0002", 2));
        // The cached size is stale; a fresh read does not use it.
        assertEquals(script.server.size(), fresh(view));
        assertEquals("uncached " + first + "-eof", script.last());
        assertFalse(script.calls.contains("length"));
        assertTrue(has(view, "0002", 2));
        long reads = script.reads();
        assertEquals(script.server.size(), fresh(view));
        assertEquals("an unchanged file costs one read that returns nothing", reads + 1, script.reads());
    }

    @Test public void eachQueryReadsOnlyThePrefixItsReadCovered() throws IOException {
        var script = new Script();
        script.append(record("0001", 1));
        var view = view(script);
        long early = fresh(view);
        script.append(record("0001", 2));
        long late = fresh(view);
        assertTrue(late > early);
        assertEquals(1, view.newest("0001", 9, early).ts());
        assertEquals(2, view.newest("0001", 9, late).ts());
    }

    @Test public void aFreshReadStopsAtAPartialRecordAndResumesFromItsStart() throws IOException {
        var script = new Script();
        script.append(record("0001", 1));
        long boundary = script.server.size();
        byte[] second = record("0002", 2);
        script.append(Arrays.copyOf(second, second.length / 2));
        var view = view(script);
        assertEquals(boundary, fresh(view));
        script.server.reset();
        script.server.writeBytes(SegmentFormat.MAGIC);
        script.append(record("0001", 1));
        script.append(second);
        fresh(view);
        assertEquals("uncached " + boundary + "-eof", script.last());
        assertTrue(has(view, "0002", 2));
    }

    @Test public void freshCorruptionWithASuccessorFailsAfterOneRetry() throws IOException {
        var script = new Script();
        script.append(record("0001", 1));
        byte[] bad = record("0002", 2);
        bad[bad.length - 1] ^= 1;
        script.append(bad);
        script.append(record("0003", 3));
        var view = view(script);
        try {
            fresh(view);
            fail("a forced record that never validates is corruption");
        } catch (IOException expected) {
            assertTrue(expected.getMessage().contains("Corrupt segment record"));
        }
        assertEquals(2, script.uncachedReads());
    }

    @Test public void aFreshTornTailWithoutASuccessorIsNotAnError() throws IOException {
        var script = new Script();
        script.append(record("0001", 1));
        long boundary = script.server.size();
        byte[] torn = record("0002", 2);
        torn[torn.length - 1] ^= 1;
        script.append(torn);
        var view = view(script);
        assertEquals(boundary, fresh(view));
        assertEquals(boundary, fresh(view));
        assertFalse(has(view, "0002", 2));
    }

    // ---- Same mount ----

    @Test public void aSameMountWriterIsReadFreshThroughTheCachedSizeAndPageCache() throws IOException {
        var script = new Script();
        script.append(record("0001", 1));
        script.observeAll();
        var view = view(script, true);
        assertTrue(view.sameMount());
        assertEquals(script.server.size(), fresh(view));
        assertEquals("read 0-" + script.server.size(), script.last());
        assertEquals(0, script.uncachedReads());
        // A same-superblock writer's appends reach the cached size before they are forced.
        script.append(record("0002", 2));
        script.observeAll();
        assertTrue(has(view, "0002", 2, fresh(view)));
        assertEquals(0, script.uncachedReads());
    }

    @Test public void aSameMountTornCachedTailFallsBackToTheServer() throws IOException {
        var script = new Script();
        script.append(record("0001", 1));
        long boundary = script.server.size();
        byte[] second = record("0002", 2);
        script.append(second);
        script.observeAll();
        byte[] torn = script.server.toByteArray();
        Arrays.fill(torn, (int) boundary + 6, torn.length, (byte) 0);
        script.cached = torn;
        var view = view(script, true);
        fresh(view);
        fresh(view);
        assertTrue(script.last().startsWith("uncached " + boundary));
        assertTrue(has(view, "0002", 2));
    }

    @Test public void otherProcessesWritersAreNotSameMountUnlessConfigured() throws IOException {
        var script = new Script();
        script.append(record("0001", 1));
        script.observeAll();
        var view = view(script, false);
        assertFalse(view.sameMount());
        fresh(view);
        assertEquals("uncached 0-eof", script.last());
    }
}
