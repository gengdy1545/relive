package org.relive;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.LongAdder;

/** One client's counters and latency histograms. */
final class ClientMetrics {
    /** File kinds a scan may read, in the order of the per-kind counters. */
    static final int ACTIVE = 0, SEALED = 1, LEVEL0 = 2, LEVEL1 = 3;
    private static final String[] KINDS = {"active", "sealed", "level0", "level1"};

    final LongAdder writes = new LongAdder(), writtenRows = new LongAdder(), appendedBytes = new LongAdder(),
            queries = new LongAdder(), runOpens = new LongAdder(),
            prepared = new LongAdder(), preparationFailures = new LongAdder(),
            rotations = new LongAdder(), rotationFailures = new LongAdder(),
            spareWaitsInFlight = new LongAdder(), spareWaitsAfterFailure = new LongAdder(),
            sealed = new LongAdder(), sealFailures = new LongAdder(),
            publications = new LongAdder(), publicationRetries = new LongAdder(),
            metadataNanos = new LongAdder(), segmentNanos = new LongAdder(), queryNanos = new LongAdder();
    /** Queries by consistency, and observed queries that took a fresh layout because layouts are not shared. */
    final LongAdder freshQueries = new LongAdder(), afterQueries = new LongAdder(), observedQueries = new LongAdder(),
            observedFreshLayouts = new LongAdder();
    /** Encoding a request; waiting for its writer; the positional write; the force; a rotation's publication. */
    final Latency encode = new Latency(), writerWait = new Latency(), write = new Latency(), fsync = new Latency(),
            rotation = new Latency(), spareWait = new Latency(),
            prepare = new Latency(), prepareCreate = new Latency(), prepareRegister = new Latency();
    /**
     * A write's time from asking for its writer to its force, apart for requests that published a rotation, requests
     * that waited for the lock while another request rotated, and the others.
     */
    final Latency appendNormal = new Latency(), appendRotating = new Latency(), appendBehindRotation = new Latency();
    /**
     * Query stages: obtaining the layout, choosing candidate files, bringing segments up to the query's bounds (apart for
     * active tails and sealed loads), searching SSTs, merging and emitting rows, and the whole query.
     */
    final Latency queryLayout = new Latency(), querySelect = new Latency(), queryActive = new Latency(),
            querySealed = new Latency(), querySst = new Latency(), queryMerge = new Latency(), queryTotal = new Latency();
    /** The age of the layout a query took, from the start of the head read or append that established it. */
    final Latency queryLayoutAge = new Latency();

    LongAdder consistency(String kind) {
        return switch (kind) {
            case "fresh" -> freshQueries;
            case "after" -> afterQueries;
            default -> observedQueries;
        };
    }

    /**
     * Per scan and file kind: files holding data in the query's layout, the candidates their descriptors leave, and
     * the SSTs a point scan's Bloom filter excludes or whose blocks a scan searches.
     */
    final LongAdder scans = new LongAdder();
    final LongAdder[] layoutFiles = adders(4), candidates = adders(4), bloomNegatives = adders(4), searched = adders(4);
    /** Per query and file kind: distinct files the query read rows from. */
    final LongAdder[] accessed = adders(4);
    /** Versions a query's merge or point lookup compared. */
    final LongAdder versionsCompared = new LongAdder(), rowsReturned = new LongAdder(), scanLimits = new LongAdder();
    /**
     * Reads of segment files, level-0 SST files and level-1 objects, counted where they happen: a file shared through
     * the process cache counts toward the client that opened it, once however many queries use it.
     */
    final CfsIo segmentIo = new CfsIo(), level0Io = new CfsIo(), level1Io = new CfsIo();

    private static LongAdder[] adders(int count) {
        var adders = new LongAdder[count];
        for (int i = 0; i < count; i++) adders[i] = new LongAdder();
        return adders;
    }

    Map<String, Long> reads() {
        var reads = new LinkedHashMap<String, Long>();
        reads.put("fresh_queries", freshQueries.sum());
        reads.put("after_queries", afterQueries.sum());
        reads.put("observed_queries", observedQueries.sum());
        reads.put("observed_fresh_layouts", observedFreshLayouts.sum());
        reads.put("scans", scans.sum());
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
        timings.put("prepare", prepare.snapshot());
        timings.put("prepare_create", prepareCreate.snapshot());
        timings.put("prepare_register", prepareRegister.snapshot());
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
        timings.put("prepare", prepare.fine());
        timings.put("prepare_create", prepareCreate.fine());
        timings.put("prepare_register", prepareRegister.fine());
        timings.put("append_normal", appendNormal.fine());
        timings.put("append_rotating", appendRotating.fine());
        timings.put("append_behind_rotation", appendBehindRotation.fine());
        timings.put("query_layout", queryLayout.fine());
        timings.put("query_layout_age", queryLayoutAge.fine());
        timings.put("query_select", querySelect.fine());
        timings.put("query_active", queryActive.fine());
        timings.put("query_sealed", querySealed.fine());
        timings.put("query_sst", querySst.fine());
        timings.put("query_merge", queryMerge.fine());
        timings.put("query_total", queryTotal.fine());
        return timings;
    }
}
