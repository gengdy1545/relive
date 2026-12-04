package org.relive;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.TreeMap;
import java.util.UUID;

/** Creates maintenance inputs directly; activation waiting is exercised by the client and writer tests. */
final class SealedFixtureWriter implements AutoCloseable {
    private final Path directory;
    private final MemoryMetaStore store;
    private final MetaStore.Shard shard;
    private final long segmentBytes;
    private final String owner = "fixture-" + UUID.randomUUID();
    private SegmentWriter segment;

    SealedFixtureWriter(Path directory, MemoryMetaStore store, MetaStore.Shard shard, long segmentBytes) {
        this.directory = directory;
        this.store = store;
        this.shard = shard;
        this.segmentBytes = segmentBytes;
    }

    void write(List<Protocol.Mutation> mutations) throws IOException {
        if (segment == null) {
            segment = SegmentWriter.create(directory, UUID.randomUUID());
            store.land(shard, new LayoutEvent.Ready(UUID.randomUUID(), segment.id(), owner, System.currentTimeMillis()));
            store.land(shard, new LayoutEvent.Rotate(UUID.randomUUID(), owner, List.of(), segment.id(), System.currentTimeMillis()));
        }
        var rows = new TreeMap<SortedRun.Row, SortedRun.Row>();
        for (var mutation : mutations) {
            var row = new SortedRun.Row(mutation.key(), mutation.ts(), mutation.value());
            rows.put(row, row);
        }
        segment.append(SegmentFormat.encode(rows.values()), rows.size(),
                rows.values().stream().mapToLong(SortedRun.Row::ts).min().orElseThrow(),
                rows.values().stream().mapToLong(SortedRun.Row::ts).max().orElseThrow(),
                rows.firstKey().key(), rows.lastKey().key(), new ClientMetrics());
        if (segment.durable() >= segmentBytes) close();
    }

    @Override public void close() throws IOException {
        if (segment == null) return;
        store.land(shard, new LayoutEvent.Seal(UUID.randomUUID(), owner, List.of(segment.sealed()), System.currentTimeMillis()));
        segment.close();
        segment = null;
    }
}
