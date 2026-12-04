package org.relive;

import java.io.IOException;
import java.util.List;
import java.util.Objects;
import java.util.function.Consumer;

/** Merges each source's visible rows: per key the newest version wins, tombstones hide the key. */
final class IndexReads {
    private IndexReads() {}

    /** Sources yield at most one row per key, its newest version at or below the read timestamp. */
    static void scan(Protocol.Scan scan, List<SortedRun.Rows> sources, Consumer<Protocol.Entry> sink) throws IOException {
        scan(scan, sources, sink, new java.util.concurrent.atomic.LongAdder());
    }

    /** As {@link #scan(Protocol.Scan, List, Consumer)}, adding the candidate versions it compared to {@code compared}. */
    static void scan(Protocol.Scan scan, List<SortedRun.Rows> sources, Consumer<Protocol.Entry> sink,
                     java.util.concurrent.atomic.LongAdder compared) throws IOException {
        var merged = SortedRun.merge(sources, scan.descending());
        SortedRun.Row pending = merged.next();
        long found = 0, versions = 0;
        while (pending != null && (scan.limit() == 0 || found < scan.limit())) {
            String key = pending.key();
            SortedRun.Row best = pending;
            do {
                best = newest(best, pending);
                versions++;
                pending = merged.next();
            } while (pending != null && pending.key().equals(key));
            if (best.value() != null) {
                sink.accept(new Protocol.Entry(best.key(), best.ts(), best.value()));
                found++;
            }
        }
        compared.add(versions);
    }

    /** Keeps the newer version; copies of one version must agree. */
    static SortedRun.Row newest(SortedRun.Row current, SortedRun.Row candidate) throws IOException {
        if (current == null) return candidate;
        if (candidate.ts() == current.ts()) {
            if (!Objects.equals(candidate.value(), current.value()))
                throw new IOException("Conflicting values of version " + candidate.key() + "@" + candidate.ts());
            return current;
        }
        return candidate.ts() > current.ts() ? candidate : current;
    }
}
