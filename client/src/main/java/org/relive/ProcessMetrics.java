package org.relive;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

/**
 * Counters of process-wide mechanisms shared by every client: segment tail reads and decoding, the read cache and
 * native buffers. Cumulative; a reporter takes differences of snapshots.
 */
final class ProcessMetrics {
    private ProcessMetrics() {}

    // ---- Growing-tail refreshes, by how the readable end was found ----
    /** Bounded by this process's writer: its durable end, read through the page cache. */
    static final LongAdder tailLocal = new LongAdder();
    /** Uncached read from the decoded end to the server's end of file, exact (native) or block aligned (Java). */
    static final LongAdder tailDirectExact = new LongAdder(), tailDirectAligned = new LongAdder();
    /** A writer in another process sharing this host's superblock: the same size and page cache. */
    static final LongAdder tailSameMount = new LongAdder();
    /**
     * Refreshes that ended before the end of file they observed, and the bytes between: a record still arriving, torn or
     * stale cached bytes, or a write whose force failed. Observed length minus verified record end.
     */
    static final LongAdder tailUnverified = new LongAdder(), tailUnverifiedBytes = new LongAdder();
    /** Refreshes that found no bytes to read past the decoded end. */
    static final LongAdder tailSkips = new LongAdder();
    /** Bytes between the decoded end and the bound a refresh chose, when it knew the bound before reading. */
    static final LongAdder tailNewBytes = new LongAdder();
    /** Bytes requested from and returned by the file system, and returned bytes before the decoded end (re-read). */
    static final LongAdder tailRequestedBytes = new LongAdder(), tailReturnedBytes = new LongAdder(),
            tailDuplicateBytes = new LongAdder();
    static final LongAdder tailShortReads = new LongAdder(), tailUncachedRetries = new LongAdder(),
            tailSuccessorRetries = new LongAdder();
    /** Views of local segments that found no open shared read descriptor and opened their own, in a query. */
    static final LongAdder sharedChannelFallbacks = new LongAdder();
    /** Native reads refused as unaligned, after which the view uses aligned Java reads. */
    static final LongAdder unalignedFallbacks = new LongAdder();
    static final Latency tailRead = new Latency();

    // ---- Sealed segment loads ----
    static final LongAdder sealedLoads = new LongAdder(), sealedLoadBytes = new LongAdder(), sealedLocalLoads = new LongAdder(),
            sealedStreamScans = new LongAdder(), sealedStreamBytes = new LongAdder();

    // ---- Decoding ----
    static final LongAdder decodedRecords = new LongAdder(), decodedRows = new LongAdder(), decodedBytes = new LongAdder();
    // decodedRows counts validated wire rows. Materialization includes repeated point hits and range promotion.
    static final LongAdder materializedRows = new LongAdder(), pointBlocks = new LongAdder(),
            pointBloomNegatives = new LongAdder(), pointPromotions = new LongAdder();
    static final Latency decode = new Latency();

    // ---- Segment views in the read cache ----
    static final LongAdder viewOpens = new LongAdder();
    /** A view of a segment opened again after an earlier view of it was evicted: it decodes from the header. */
    static final LongAdder rebuilds = new LongAdder(), activeRebuilds = new LongAdder(),
            rebuildRows = new LongAdder(), rebuildBytes = new LongAdder();

    // ---- Read cache evictions, by kind ----
    static final LongAdder activeEvictions = new LongAdder(), sealedEvictions = new LongAdder(), sstEvictions = new LongAdder(),
            resourceEvictedBytes = new LongAdder(), blockEvictions = new LongAdder(), blockEvictedBytes = new LongAdder(),
            blockLoads = new LongAdder(), blockHits = new LongAdder(), blockLoadedBytes = new LongAdder();

    // ---- Adaptive L1 tile prefetch & retired cache purge ----
    static final LongAdder prefetchTiles = new LongAdder(), prefetchBlocks = new LongAdder(),
            prefetchBytes = new LongAdder(), prefetchHits = new LongAdder(),
            prefetchWastedEvictions = new LongAdder(), prefetchBreakerTrips = new LongAdder(),
            retiredRunsPurged = new LongAdder(), retiredBlocksPurged = new LongAdder(),
            retiredSegmentsPurged = new LongAdder();

    // ---- Transient memory ----
    /** Bytes read from files and not yet decoded or dropped. */
    static final AtomicLong inFlightReadBytes = new AtomicLong();
    static final AtomicLong peakInFlightReadBytes = new AtomicLong();

    static void reading(long bytes) {
        long now = inFlightReadBytes.addAndGet(bytes);
        long peak;
        while (now > (peak = peakInFlightReadBytes.get()) && !peakInFlightReadBytes.compareAndSet(peak, now)) { /* retry */ }
    }

    static void done(long bytes) { inFlightReadBytes.addAndGet(-bytes); }

    static Map<String, Object> snapshot() {
        var out = new LinkedHashMap<String, Object>();
        out.put("tail_local", tailLocal.sum());
        out.put("tail_direct_exact", tailDirectExact.sum());
        out.put("tail_direct_aligned", tailDirectAligned.sum());
        out.put("tail_same_mount", tailSameMount.sum());
        out.put("tail_unverified", tailUnverified.sum());
        out.put("tail_unverified_bytes", tailUnverifiedBytes.sum());
        out.put("tail_skips", tailSkips.sum());
        out.put("tail_new_bytes", tailNewBytes.sum());
        out.put("tail_requested_bytes", tailRequestedBytes.sum());
        out.put("tail_returned_bytes", tailReturnedBytes.sum());
        out.put("tail_duplicate_bytes", tailDuplicateBytes.sum());
        out.put("tail_short_reads", tailShortReads.sum());
        out.put("tail_uncached_retries", tailUncachedRetries.sum());
        out.put("tail_successor_retries", tailSuccessorRetries.sum());
        out.put("shared_channel_fallbacks", sharedChannelFallbacks.sum());
        out.put("unaligned_fallbacks", unalignedFallbacks.sum());
        out.put("sealed_loads", sealedLoads.sum());
        out.put("sealed_local_loads", sealedLocalLoads.sum());
        out.put("sealed_load_bytes", sealedLoadBytes.sum());
        out.put("sealed_stream_scans", sealedStreamScans.sum());
        out.put("sealed_stream_bytes", sealedStreamBytes.sum());
        out.put("decoded_records", decodedRecords.sum());
        out.put("decoded_rows", decodedRows.sum());
        out.put("materialized_rows", materializedRows.sum());
        out.put("point_blocks", pointBlocks.sum());
        out.put("point_bloom_negatives", pointBloomNegatives.sum());
        out.put("point_promotions", pointPromotions.sum());
        out.put("decoded_bytes", decodedBytes.sum());
        out.put("view_opens", viewOpens.sum());
        out.put("rebuilds", rebuilds.sum());
        out.put("active_rebuilds", activeRebuilds.sum());
        out.put("rebuild_rows", rebuildRows.sum());
        out.put("rebuild_bytes", rebuildBytes.sum());
        out.put("active_evictions", activeEvictions.sum());
        out.put("sealed_evictions", sealedEvictions.sum());
        out.put("sst_evictions", sstEvictions.sum());
        out.put("resource_evicted_bytes", resourceEvictedBytes.sum());
        out.put("block_evictions", blockEvictions.sum());
        out.put("block_evicted_bytes", blockEvictedBytes.sum());
        out.put("block_loads", blockLoads.sum());
        out.put("block_loaded_bytes", blockLoadedBytes.sum());
        out.put("block_hits", blockHits.sum());
        out.put("prefetch_tiles", prefetchTiles.sum());
        out.put("prefetch_blocks", prefetchBlocks.sum());
        out.put("prefetch_bytes", prefetchBytes.sum());
        out.put("prefetch_hits", prefetchHits.sum());
        out.put("prefetch_wasted_evictions", prefetchWastedEvictions.sum());
        out.put("prefetch_breaker_trips", prefetchBreakerTrips.sum());
        out.put("retired_runs_purged", retiredRunsPurged.sum());
        out.put("retired_blocks_purged", retiredBlocksPurged.sum());
        out.put("retired_segments_purged", retiredSegmentsPurged.sum());
        out.put("in_flight_read_bytes", inFlightReadBytes.get());
        out.put("peak_in_flight_read_bytes", peakInFlightReadBytes.get());
        out.put("native_io", NativeIo.available());
        out.put("local_segments", LocalSegments.size());
        out.put("closed_local_descriptors", LocalSegments.openClosed());
        out.put("direct_buffers", DirectBuffers.allocatedBytes());
        out.put("direct_buffers_peak", DirectBuffers.peakBytes());
        return out;
    }

    static Map<String, long[]> fine() {
        var out = new LinkedHashMap<String, long[]>();
        out.put("tail_read", tailRead.fine());
        out.put("decode", decode.fine());
        return out;
    }
}
