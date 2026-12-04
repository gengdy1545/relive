package org.relive;

import java.util.concurrent.atomic.LongAdder;

/** Read counters of files or objects: opens, read requests and bytes read. */
final class CfsIo {
    record FileReads(long opens, long preads, long bytes) {}

    private final LongAdder opens = new LongAdder(), preads = new LongAdder(), reads = new LongAdder();

    void opening() { opens.increment(); }
    void pread() { preads.increment(); }
    void read(int bytes) { if (bytes > 0) reads.add(bytes); }
    FileReads fileReads() { return new FileReads(opens.sum(), preads.sum(), reads.sum()); }
}
