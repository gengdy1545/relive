package org.relive;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.LongAdder;

/** One client's counters and latency histograms. */
final class ClientMetrics {
    /** File kinds a scan may read, in the order of the per-kind counters. */
    static final int ACTIVE = 0, SEALED = 1, LEVEL0 = 2, LEVEL1 = 3, READY = 4;
    private static final String[] KINDS = {"active", "sealed", "level0", "level1", "ready"};

    final LongAdder writes = new LongAdder(), writtenRows = new LongAdder(), appendedBytes = new LongAdder(),
            queries = new LongAdder(), runOpens = new LongAdder(),
            prepared = new LongAdder(), preparationFailures = new LongAdder(),
            rotations = new LongAdder(), rotationFailures = new LongAdder(),
            spareWaitsInFlight = new LongAdder(), spareWaitsAfterFailure = new LongAdder(),
            activationWaitingWrites = new LongAdder(),
            sealed = new LongAdder(), sealFailures = new LongAdder(),
            publications = new LongAdder(), publicationRetries = new LongAdder(),
            metadataNanos = new LongAdder(), segmentNanos = new LongAdder(), queryNanos = new LongAdder();
    /**
     * Encoding, writer queueing, positional writes, force and rotation. Activation histograms measure eligibility
     * wait attempts, including zero waits and failed/interrupted attempts; the initial histogram covers the first segment.
     */
    final Latency encode = new Latency(), writerWait = new Latency(), write = new Latency(), fsync = new Latency(),
            rotation = new Latency(), spareWait = new Latency(),
            activationWait = new Latency(), initialActivationWait = new Latency(),
            prepare = new Latency(), prepareCreate = new Latency(), prepareRegister = new Latency();
    /**
     * A write's time from asking for its writer to its force, apart for requests that published a rotation, requests
     * that waited for the lock while another request rotated, and the others.
     */
    final Latency appendNormal = new Latency(), appendRotating = new Latency(), appendBehindRotation = new Latency();
    /**
     * Query stages: obtaining the layout, choosing candidate files, bringing segments up to the query's bounds (apart for
     * growing tails and sealed loads), searching SSTs, merging and emitting rows, and the whole query.
     */
    final Latency queryLayout = new Latency(), querySelect = new Latency(), queryGrowing = new Latency(),
            querySealed = new Latency(), querySst = new Latency(), queryMerge = new Latency(), queryTotal = new Latency();
    /** The age of the layout a query took, from the start of the head read or append that established it. */
    final Latency queryLayoutAge = new Latency();

    /**
     * Per scan and file kind: files holding data in the query's layout, the candidates their descriptors leave, and
     * the SSTs a point scan's Bloom filter excludes or whose blocks a scan searches.
     */
    final LongAdder scans = new LongAdder();
    final LongAdder readySkippedFreshLayout = new LongAdder(), readySkippedAbsence = new LongAdder();
    final LongAdder[] layoutFiles = adders(5), candidates = adders(5), bloomNegatives = adders(4), searched = adders(4);
    /** Per query and file kind: distinct files the query read rows from. */
    final LongAdder[] accessed = adders(5);
    /** Versions a query's merge or point lookup compared. */
    final LongAdder versionsCompared = new LongAdder(), rowsReturned = new LongAdder(), scanLimits = new LongAdder();
    /**
     * Reads of segment files, level-0 SST files and level-1 objects, counted where they happen: a file shared through
     * the process cache counts toward the client that opened it, once however many queries use it.
     */
    final CfsIo segmentIo = new CfsIo(), level0Io = new CfsIo(), level1Io = new CfsIo();
    final SstTimings level0Sst = new SstTimings(), level1Sst = new SstTimings();

    /** One sample per SortedRun.Input call. A range may span several blocks or require several file reads. */
    static final class SstTimings {
        final Latency size = new Latency();
        private final Latency openRead = new Latency(), dataRead = new Latency();
        private final LongAdder openBytes = new LongAdder(), dataBytes = new LongAdder();

        void read(boolean opening, long nanos, int requested, int returned) {
            (opening ? openRead : dataRead).record(nanos, returned == requested);
            if (returned > 0) (opening ? openBytes : dataBytes).add(returned);
        }

        private static long[] snapshot(Latency timing, LongAdder bytes) {
            var counts = timing.snapshot();
            counts[2] = bytes.sum();
            return counts;
        }

        void addTo(Map<String, long[]> timings, String level, boolean fine) {
            timings.put(level + "_size", fine ? size.fine() : size.snapshot());
            timings.put(level + "_open_read", fine ? openRead.fine() : snapshot(openRead, openBytes));
            timings.put(level + "_data_read", fine ? dataRead.fine() : snapshot(dataRead, dataBytes));
        }
    }

    private static LongAdder[] adders(int count) {
        var adders = new LongAdder[count];
        for (int i = 0; i < count; i++) adders[i] = new LongAdder();
        return adders;
    }

    Map<String, Long> reads() {
        var reads = new LinkedHashMap<String, Long>();
        reads.put("scans", scans.sum());
        reads.put("ready_skipped_fresh_layout", readySkippedFreshLayout.sum());
        reads.put("ready_skipped_absence", readySkippedAbsence.sum());
        for (int kind = 0; kind < KINDS.length; kind++) {
            reads.put("layout_" + KINDS[kind], layoutFiles[kind].sum());
            reads.put("candidate_" + KINDS[kind], candidates[kind].sum());
            reads.put("accessed_" + KINDS[kind], accessed[kind].sum());
        }
        for (int kind = LEVEL0; kind <= LEVEL1; kind++) {
            reads.put("bloom_negative_" + KINDS[kind], bloomNegatives[kind].sum());
            reads.put("searched_" + KINDS[kind], searched[kind].sum());
        }
        reads.put("versions_compared", versionsCompared.sum());
        reads.put("rows_returned", rowsReturned.sum());
        io(reads, "segment", segmentIo);
        io(reads, "level0", level0Io);
        io(reads, "level1", level1Io);
        return reads;
    }

    private static void io(Map<String, Long> reads, String name, CfsIo io) {
        var counted = io.fileReads();
        reads.put(name + "_opens", counted.opens());
        reads.put(name + "_reads", counted.preads());
        reads.put(name + "_read_bytes", counted.bytes());
    }

    Map<String, long[]> timings() {
        var timings = new LinkedHashMap<String, long[]>();
        timings.put("encode", encode.snapshot());
        timings.put("writer_wait", writerWait.snapshot());
        timings.put("append_write", write.snapshot());
        timings.put("append_fsync", fsync.snapshot());
        timings.put("rotation", rotation.snapshot());
        timings.put("spare_wait", spareWait.snapshot());
        timings.put("activation_wait", activationWait.snapshot());
        timings.put("initial_activation_wait", initialActivationWait.snapshot());
        timings.put("prepare", prepare.snapshot());
        timings.put("prepare_create", prepareCreate.snapshot());
        timings.put("prepare_register", prepareRegister.snapshot());
        level0Sst.addTo(timings, "level0", false);
        level1Sst.addTo(timings, "level1", false);
        return timings;
    }

    /** Every histogram in the fine layout of {@link Latency#fine}. */
    Map<String, long[]> fineTimings() {
        var timings = new LinkedHashMap<String, long[]>();
        timings.put("encode", encode.fine());
        timings.put("writer_wait", writerWait.fine());
        timings.put("append_write", write.fine());
        timings.put("append_fsync", fsync.fine());
        timings.put("rotation", rotation.fine());
        timings.put("spare_wait", spareWait.fine());
        timings.put("activation_wait", activationWait.fine());
        timings.put("initial_activation_wait", initialActivationWait.fine());
        timings.put("prepare", prepare.fine());
        timings.put("prepare_create", prepareCreate.fine());
        timings.put("prepare_register", prepareRegister.fine());
        timings.put("append_normal", appendNormal.fine());
        timings.put("append_rotating", appendRotating.fine());
        timings.put("append_behind_rotation", appendBehindRotation.fine());
        timings.put("query_layout", queryLayout.fine());
        timings.put("query_layout_age", queryLayoutAge.fine());
        timings.put("query_select", querySelect.fine());
        timings.put("query_growing", queryGrowing.fine());
        timings.put("query_sealed", querySealed.fine());
        timings.put("query_sst", querySst.fine());
        timings.put("query_merge", queryMerge.fine());
        timings.put("query_total", queryTotal.fine());
        level0Sst.addTo(timings, "level0", true);
        level1Sst.addTo(timings, "level1", true);
        return timings;
    }
}
