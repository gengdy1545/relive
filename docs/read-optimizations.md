# Random read options

The default client keeps the existing read, publication and storage formats. These options
require no new SSTs, metadata migration or service.

## Reuse data already read

Set `-Drelive.experimental.openingPoints=true` before opening a client to try this path.
Only L1 points can use it, including point cursors in a mixed request. A point that opened
the SST may use complete blocks already inside its 64 KiB directory read. The opened run
does not retain that buffer. Each demanded block still passes the ordinary header, checksum,
slot and directory checks. A partial block takes the ordinary read.

If a block starts exactly at the requested key and the lesser of the snapshot and run maximum
timestamp, the search can start there. A key match alone cannot exclude a newer visible
version in the preceding block. All other sources still compete at the caller's snapshot,
including tombstones. Existing cache hits, L0 reads, ranges and maintenance retain their
normal I/O paths.

## Read independent L1 blocks together

Set `-Drelive.experimental.batchPoints=true` before opening a client. This opt-in
path operates inside one existing all-point request. It needs at least two point
scans with L1 candidates and no eligible L0 candidates anywhere in the group. It
includes opening reuse and the exact fence shortcut above for eligible batches.
Other requests use the existing path with their own `openingPoints` setting.

The caller pins files, opens directories serially and checks the normal Bloom
filter and snapshot bounds. Before scheduling a miss on an already open file,
the caller can resolve a complete point hit from one resident block. A miss or
an inconclusive block still goes through the normal batch planner. The request
retains decoded blocks so that a later opening hit cannot evict the only copy
needed by a duplicate point. The batch shares block reads on each file.
It reads adjacent demanded blocks in a single range up to 256 KiB, without
bridging a gap. If a version history may cross a block boundary, the reader
searches the preceding block first. It requests the next block only if needed
and its first key matches. A second round can therefore be necessary.

The caller and at most three extra readers run data reads. All clients in the
JVM share three helper permits. With none available the caller runs the work
itself. There is no wait for another request to arrive. Each load claims its
blocks when it starts. The caller waits for shared loads within the query
deadline and drains its own started reads before releasing pins or delivering
results. An in-progress storage operation can delay return past the deadline.
Results retain scan order and duplicate positions, with the same snapshot and
deletion rules. Physical cache eviction order can change under contention.

## Choose a reader for an intact group

Use one `FileReadAffinity` per burst on a caller with four interchangeable readers.
Supply a stable preference in 0 through 3, for example from an existing file hint for
the first key. Avoid a metadata fetch just to make this choice.

```java
var placement = new FileReadAffinity();
// For each all-point request after the caller's usual ordering and snapshot checks
int reader = placement.assign(request, preferredReader);
readers.get(reader).stream(shard, request, sink);
```

All duplicates count. If the preferred reader would exceed the least assigned count by
more than eight points, the least assigned reader takes the entire group. A group can
contain 32 points. The rule measures assignments within a burst and provides no limit
on queue time or outstanding bytes. Mixed requests use the normal caller path.
A stale preference affects locality only. Readers still resolve the current layout and
check live tails. The helper never sends a request or advances a snapshot.

## Evidence and limits

In generated EC2 and S3 comparisons on 23 December 2026, the original implementation of
opening reuse and exact fences saved calls in 224 of 480 matched point pairs. No pair
added calls or bytes. The set deliberately emphasized boundaries. The separate placement
experiment used four serially exercised caches. The combined placement and inline index
saved requests on three of four shapes and tied on irregular skew. Placement alone has
no demonstrated general advantage over least-assigned dispatch. These experiments used
the research branch. This port has separate local regression coverage.

A separate EC2 diagnostic on client revision `66d5384` timed eight-point
`stream` requests against one 51–68 MiB generated SST with in-process metadata
and real S3 ranges over warm HTTP connections. Each request started with a
cold client cache. Both modes enabled opening reuse. Across 64 pairs per
geometry, median time fell from 264 to 118 ms for scattered blocks, 261 to
89 ms for four pairs and 259 to 84 ms for adjacent blocks. Including two
directory reads, GET counts changed from 10 to 10, 6 and 3 respectively.
Bytes matched in every pair. The later resident shortcut has separate local
coverage. These timings cover a single-file diagnostic with an instrumented
transport. They do not establish concurrent throughput or a default setting.

The research branch also tests cache packing, directory length hints and optional inline
L1 indexes. Inline indexes can remove a cold directory request but an unresolved negative
can cost an extra read. None of these format or cache changes is required here. Promotion
still requires matched workload comparisons and first independent post-ACK visibility tests.

## Exact L1 directory length

A large Bloom filter can push the directory beyond the normal 64 KiB opening
read. An upgraded maintainer can request a version 2 Lower with
`-Drelive.experimental.directoryHints=true`. The default still produces version
1 work. Flush and the SST bytes are unchanged. Upgrade every metadata reader
and worker before enabling this experiment. Turning it off stops emitting
new hints. Existing hinted events, runs and checkpoints still need upgraded
readers.

The optional integer `tailBytes` counts the directory and its 24-byte footer.
Only L1 lengths above 64 KiB through 4 MiB that leave room for the header
qualify. A reader uses the hint for the first range, validates the footer,
fetches any missing prefix and checks the entire directory CRC before use.
Hints do not bypass Bloom, version or block validation. Legacy descriptors
omit the field. Merge requests exclude input hints. Large worker responses
and Lower events drop output hints before the normal publication size check.
