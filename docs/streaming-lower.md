# Streaming L1 inputs during maintenance

A lower receives a frozen set of overlapping L0 runs and disjoint L1 runs. Opening every L1 run before the merge pins a directory, block cursor and up to a 4 MiB read-ahead window per input. The number of L1 files is independent of the L0 byte cap.

The experimental worker orders L1 descriptors by inclusive lower key, rejects overlaps and treats the ordered files as one source in the merge. It opens the next object only after closing its predecessor. Every cursor applies the same half-open worker bounds. Emitted rows must fall within the current descriptor. The worker checks the deadline before opening each object and releases open inputs on failure. The merge preserves all versions, rejects conflicting duplicates, coalesces identical versions and respects output key boundaries.

The limit is one **live L1 input per worker**, excluding output verification. L0 runs still open together. The descriptor list and outputs still scale with file count. Parallel range workers have independent limits. Read-ahead, object selection, upload, lease fencing, retirement and publication protocols are unchanged. Late failures can leave unreferenced outputs under the existing lifecycle rules.

Run `mvn -o -pl client -Dtest=StreamingLowerTest,MaintenanceTest test` with JDK 17. The direct worker tests include reversed descriptors, a key gap, exclusive upper bounds, duplicate versions, tombstones, invalid overlaps and a late open failure. Use separate matched tests for memory and end-to-end performance. A bound on live object readers alone establishes neither a heap limit nor a throughput gain.
