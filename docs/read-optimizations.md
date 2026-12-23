# Random read options

The default client keeps the existing read, publication and storage formats. The following
two choices are independent. Neither needs new SSTs, a metadata migration or a service.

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

The research branch also tests cache packing, directory length hints and optional inline
L1 indexes. Inline indexes can remove a cold directory request but an unresolved negative
can cost an extra read. None of these format or cache changes is required here. Promotion
still requires matched workload comparisons and first independent post-ACK visibility tests.
