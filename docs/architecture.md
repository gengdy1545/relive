# Architecture

Relive is an embedded, versioned ordered index. Clients share a DynamoDB metadata table, an NFSv4 filesystem for segments and level-0 SSTs, and object storage for level-1 SSTs. A separate maintenance job runs one round per invocation.

```mermaid
flowchart LR
    C[Embedded clients] -->|append + fsync| S[(NFS: segments and L0 SSTs)]
    C <-->|layout events| D[(DynamoDB)]
    C -->|range reads| O[(Object storage: L1 SSTs)]
    M[Maintenance job] -->|flush| S
    M -->|lower| O
    M <-->|lease and publication| D
```

Data moves through `active segment → sealed segment → L0 SST → L1 SST`. An active segment is queryable as soon as its writes are acknowledged.

## Data model

The caller routes operations to a shard named in the index catalog. Each entry is `(key, ts, value)`. A read at `ts` selects the newest version at or below `ts` for each key. Keys and values are opaque bytes, carried as lowercase hex by the API. Timestamps, transaction outcomes and safe read points belong to the caller.

`ReliveClient.stream` omits tombstones from point and range results. For a single key,
`ReliveClient.readVersion(shardId, key, snapshot)` uses the same point lookup and returns
the selected `Protocol.Entry` with its stored timestamp. A null value marks a tombstone,
and an empty string is a live value. The method returns `null` only if no version exists
at or below the snapshot.

Each `(key, ts)` must have one value. Repeated copies are deduplicated. Conflicting values within a request are rejected immediately; conflicts across requests fail reads and maintenance when encountered. `bind` records an input identity once in the catalog and rejects a different one.

Concurrent initialization publishes one catalog with a conditional write. Each initializer first creates its own storage directory and the shard heads. Losing initializers remove their empty directories. An initializer whose publication remains uncertain retains its directory and fails, because a delayed publication may still reference it.

## Layout

A shard's layout is a contiguous log of immutable events. Its generation is the number of events applied. Checkpoints contain complete layouts.

| State | Meaning | Read behavior |
| --- | --- | --- |
| READY | Created, forced and registered; not activated in this layout | Read as growing unless timing proves it cannot contain a prior acknowledged write |
| ACTIVE | Its writer may append | Validated prefix plus a fresh tail |
| SEALED | Final length and statistics fixed | Read only through the final length |

`ready` registers a segment. `rotate` seals a writer's old segment and activates its spare atomically. `seal` closes segments without activating a replacement. `flush` replaces sealed segments with L0 SSTs; `lower` replaces L0 and overlapping L1 SSTs with disjoint L1 SSTs. Replaced files remain readable.

Publication conditionally advances the head and inserts the event and its unique marker in one DynamoDB transaction. Retries reuse the event identity. Publishers check the current layout before appending; readers validate each event while applying it. Ordinary segment appends do not access metadata. See [storage format](format.md) for field and lifecycle constraints.

## Write

Each client has one active segment and one prepared spare per writable shard. Concurrent requests queue behind a single writer. The writer groups whole requests into one record, writes it and forces it before starting another record. A record holds at most 10,000 rows and `max_record_bytes` of payload. The queue is also bounded by `max_record_bytes` of encoded rows beyond the record being written.

With the default `group_commit.max_wait_us: 0` the writer takes queued requests immediately. A positive
budget gives concurrent writers time to join the next force. It is measured from the head request's
arrival, including queueing behind a previous force. The writer stops waiting when the budget expires,
the record fills, or the queue reaches `group_commit.target_requests` (default 4). It then takes the
whole FIFO prefix that fits. A sparse stream can pay the full wait and the scheduler may wake late.
The setting controls only the deliberate wait, with no change to the storage format.

To change this budget between phases, stop admission and drain all responses first, including
requests still being encoded. Call `ReliveClient.switchGroupWait(shard, expectedMicros, newMicros)`
once per existing writer. It compares and updates the wait under the same lock used for grouping.
A successful response identifies the client and shard, both wait values and the unchanged request
target. Equal wait values provide a control. The change is local to the open writer and leaves
the active segment, cache, configured defaults and other writers alone.

A busy, closed or read-only client cannot confirm a change. An append or force failure disqualifies
the writer even if later appends recover. A mismatch or unresolved rotation also prevents a switch.
There is no multi-client rollback. Only resume after every participant confirms. If any confirmation
fails or is missing, keep admission closed and abandon that comparison.

After a successful force, the writer publishes its durable end to readers in the same process and acknowledges every request in the record. A failed append or force retires the segment without advancing that end. The record's requests share an unknown outcome; previously acknowledged records remain valid. A failure before appending writes nothing. Retrying the same values is safe.

Opening a writable client starts spare preparation for every shard. Preparation creates and forces the segment and directory, then registers READY. Activation waits **5,200 ms after confirmation**, measured on the writer's monotonic clock. Wall-clock event timestamps do not establish eligibility. The first write also waits; `openReader` creates no writers and rejects writes.

A complete record reaching `segment_rows` or `segment_bytes` triggers rotation. Requests never split across records or segments. The filling request returns after its force; the next request or a background task seals the old segment and activates the spare. An uncertain rotation retains its event identity and spare until confirmed. An uncertain READY registration is resolved and empty-sealed before another spare is created. Closing seals the client's remaining segments.

Defaults and limits live in [client.yaml](../config/client.yaml). `prepare_timeout_ms` covers preparation and eligibility waiting and must exceed 6,200 ms. The byte threshold allows one complete record of overrun while keeping the file within the maintenance reader's 1,073,741,823-byte limit.

### Optional asynchronous writes

`new AsyncWriter(clients, shard, 8)` borrows distinct writable clients for one shard of the same
index. Reserve their writes for this queue and close the queue before closing the clients.
Each client has one worker. An idle worker takes the largest available FIFO prefix of whole
requests with disjoint keys, up to the chosen row limit (1–64) and 64 KiB of encoded payload.
It never waits to fill a batch. Use `group_commit.max_wait_us: 0` to avoid an additional wait
inside the client. A larger valid caller request goes in one call by itself.

`submit(write)` can block before admission. The queue counts waiting and executing work together,
up to 64 input rows by default (or an explicit queue row limit up to 4,096 via constructor or
`-Drelive.experimental.asyncQueueRows`, with combined payload cap via `-Drelive.experimental.asyncCombineBytes`)
and one record's encoded row budget. A single larger request can enter an empty queue within the normal
record limits. Bound upstream producers separately. Requests that share a key run in admission order.
By default a busy key at the head delays later requests; enabling `-Drelive.experimental.asyncSkipBusyKeys=true`
(or the explicit constructor flag) scans a bounded FIFO prefix so independent writes run on idle writers while
tracking all keys of skipped requests to preserve transitive per-key ordering across multi-key writes. Other keys
can complete out of order. Callers still coordinate transaction boundaries and wait for every
required write before issuing a snapshot read.

The returned `CompletionStage<Protocol.Ack>` reports the caller's own row count after the
combined write succeeds. Keep inline callbacks nonblocking. Cancelling a dependent future
leaves the write in place. A worker failure stops admission, fails unsent requests and reports
the shared failure to that group. Other executing groups keep their actual outcomes. The queue
never retries. Close drains the workers and reports any failure. This path uses the ordinary
force, segment rotation and reader visibility rules.

## Read

Every read includes writes acknowledged before the call when selecting versions at its requested timestamp. Concurrent writes may be visible. The reader selects one complete layout no older than **5,000 ms**, then samples the tails of its growing candidates after the call began.

Clients sharing a metadata location, index, storage identity and shard share one process-local layout cache. Age starts when the authoritative head observation starts, not when its events arrive. A directly successful conditional append can establish a new observation; resolving an event marker cannot. Refresh applies all events through the observed head, loading a checkpoint when necessary, before replacing the cached layout. Running queries retain their selected layout.

An absent or expired layout requires a successful refresh. A young layout remains usable during a background refresh failure. Renewal runs every 2.5 seconds with ±20% jitter and is also requested by reads past half the age limit. Closing the last client stops renewal. `layout_cache_bytes` bounds installed layouts; idle entries are evicted and rebuilt on demand.

A READY segment can skip its tail only when:

- its layout observation started at or after the query; or
- a previously installed observation omitted the segment less than 5,000 ms ago.

The second bound is retained when the registration is first discovered through incremental events. Cold loads and newly discovered checkpoint entries have no such evidence. Renewal does not extend an existing absence bound. An earlier empty tail never justifies skipping a later one.

### Visibility assumptions

If READY is absent from an admissible layout, its registration followed that layout's observation. The writer's 5.2-second wait prevents it from acknowledging data before a reader selects a layout at most 5 seconds old. With monotonic clock rates within ±1,000 ppm, the shortest writer wait exceeds the longest reader cache lifetime by more than 189 ms. Host suspension is outside this guarantee. These bounds are fixed by the implementation; clients of an index must use the same build.

NFS must serve reads issued after a successful force with the forced data. Tail reads use these paths:

| Writer | Bound and I/O |
| --- | --- |
| Same process | Published durable end; page-cache reads |
| Another process | Uncached read from the decoded end to the server's end of file |
| Another process sharing the NFS client cache, with `same_mount: page_cache` | Cached size sampled after query start; page-cache reads |

The optional same-mount path requires the native library and matching host boot ID and mount device. It is disabled by default: device reuse after remount can invalidate the shared-cache assumption. The same hostname or export is insufficient; `nosharecache` mounts do not share it. Other readers use uncached I/O.

The bundled Linux native library performs exact uncached reads. Without it, Java direct reads align to the mount's block size; `bsize=4096` avoids large aligned requests on NFS. `tail_reads: uncached` selects aligned direct reads for all segments and disables local durable-end registration.

### Validation and failures

Each query retains its own prefix bound even if another query decodes later rows. An incomplete or torn final record is retried from its start. A valid successor proves that a preceding record was forced: invalid bytes are reread uncached once, then reported as corruption. Every record within a local durable end or sealed final length must be valid. Bytes after a seal are excluded, including from an already cached view.

Once a shared segment view learns a final length, every later refresh through that view must cover the seal or fail, even if the first sealed load failed. This assumes forced bytes remain intact. Without a seal or any evidence of a longer prefix, a remote reader cannot distinguish the loss of whole trailing records from a valid shorter file.

A remote reader can observe complete bytes from a write whose force failed until it learns the seal. This is part of that write's unknown outcome. Missing sources, corruption, conflicting versions and exceeding `query_max_ms` fail the read. Rows streamed before failure are not a successful result.

### File pruning

READY and ACTIVE segments have no pruning statistics. Sealed segments and SSTs are selected by key bounds and minimum timestamp; oversized segment keys leave the corresponding bound explicitly null. Point reads also use SST Bloom filters and maximum timestamps, probing growing segments and already-cached sealed segments first (newest `maxTs` first) and probing cold sealed segments in descending-`maxTs` geometric waves (1 → 2 → 4, releasing sealed pins immediately after each wave) only when no strictly newer version already rules them out (`best.ts() > min(ts, seg.maxTs())`), which preserves duplicate-timestamp conflict detection while avoiding unnecessary sealed-segment I/O on fresh point lookups. When a sealed backlog exceeds `ReadCache`'s dedicated sealed share (`budget / 4`), only the newest cache-eligible sealed prefix is cached in `ReadCache`, while older uncached sealed segments fall back to a bounded 2 MiB streaming point scanner (`SealedPointScanner`) that verifies header, framing, CRC32C, seal metadata and intra-segment conflicts without allocating a full point index or thrashing cached SSTs. Each layout owns its derived file index: interval lookups for overlapping sealed segments and L0 files, binary search for disjoint L1 files.

Readers check file statistics as files are opened or decoded; flush checks every input statistic. A mismatch fails the operation. A wrong descriptor that excludes a file cannot be detected by the read that skipped it.

Clients share a byte-bounded cache of open files, decoded segment prefixes and SST blocks. Idle sealed segments are capped at `budget / 4` and evicted first (rank 0), followed by SSTs (rank 1), before growing active segments (rank 2). Over-budget idle resources trim immediately on unpin. Query pins can exceed the budget; process statistics report the excess. Evicted segments are decoded again from their headers.

With opt-in `-Drelive.experimental.directoryHints=true`, L1 run descriptors carry optional `tailBytes` hints up to `16 MiB` (covering full 64 MiB SST tails so cold L1 opens complete in one range GET). With opt-in `-Drelive.experimental.dropLevel1Bloom=true`, level-1 SST opens still read and CRC-verify the entire directory (including its Bloom filter length), then discard the in-memory Bloom word array and exclude its weight from `ReadCache`. Level-0 SSTs always retain their Bloom filters, and the on-disk SST format is unchanged. Point lookups on a Bloom-less disjoint L1 run skip the Bloom check and probe the single candidate block via the sparse block directory, which keeps L1 directories resident and expands block cache headroom at the cost of one block read per cold in-range absent key.

With opt-in `-Drelive.experimental.adaptiveTilePrefetch=true`, point lookups on cold L1 SSTs with at least 512 blocks can widen single-block object reads into aligned tiles (Tier 1: 8 blocks / 144 KiB; Tier 2: 16 blocks / 288 KiB) when four self-gating checks hold: `ReadCache` headroom above the reserve with no block eviction in the last 30 seconds, sufficient per-SST discovery velocity and cold-miss ratio, at least two misses in the target 256-block zone, and a rolling 5-second speculative hit-utility check (`>= 20%`, else a 60-second per-SST cooldown). Tile expansion never crosses `openingTail` or blocks on concurrent loads, decodes the demanded block before speculative neighbors so neighbor corruption cannot fail a valid read, and marks speculative blocks for exact `ReadCache` accounting.

When `LayoutCache` installs a newer generation that retires sealed segments, L0 runs, or L1 runs, those cache keys are queued until every older held layout snapshot finishes and unholds; `ReadCache` then purges their cached blocks and idle resources (or defers close until the final pin drops) directly without incrementing eviction counters or tripping the prefetch eviction-cooldown gate.

Clients in the same process with identical S3 endpoint, region, path-style mode and credentials share one reference-counted `S3Client` pool (`maxConnections=128`, TCP keep-alive, `expectContinueEnabled=false`). An S3 directory can outlive the client that opened it. A second client reading the same bucket and prefix shares the directory and cached blocks; when both clients share the same pooled `S3Client`, `forReader` reuses the opener's input directly, otherwise it opens a borrowed reader carrying the pinned ETag in `If-Match`. After the first read binds the ETag, every read verifies the returned ETag and object length from `Content-Range` without holding a monitor. A mismatch fails the read. Reusing the directory requires no additional HEAD or GET.

For foreground SST input, `Stats.timings()` and `Stats.fineTimings()` expose three stages under
each of the `level0_` and `level1_` prefixes.

| Suffix | One measurement |
| --- | --- |
| `size` | A size call, including preflight and constructor checks |
| `open_read` | A range read while opening the run, including the entire tail and any directory continuation |
| `data_read` | A later range read for one or more blocks |

The first three entries of a regular histogram give calls, failures and returned bytes.
Entry 1 of the fine histogram gives summed nanoseconds. Short or missing range responses
count as failures. A later checksum failure does not undo a successful input call. Cache
hits incur no input calls. A shared input charges the client that opened it, so sum across
all clients and sample after drain for exact reconciliation. Input times may overlap and
exclude decoding, cache waits and handle acquisition. They cannot establish a query percentile.

### Growing segment point index

Each fresh view initially retains validated records in their binary encoding. A hash table
checks duplicate versions across records. Blocks of 1,024 distinct versions track timestamp
bounds, record starts and a Bloom filter over keys. The filter only excludes blocks in the
already validated prefix. Each lookup checks the exact key, version and the query's prefix
bound before constructing the winning row. A record can span blocks with one shared bound.
The index is process-local and disposable. The wire format, force boundary and required
tail reads are unchanged.

At a normal seal the point index verifies the exact timestamp extrema and any declared
key bounds directly against the validated binary rows. Each declared endpoint must occur
and all keys must be inside the bounds. Validation runs once per successful seal load.
The first range cursor or a shorter seal that excludes previously read records promotes
that view to the ordered index. Future appends use the ordered representation
until eviction. Promotion temporarily retains both
representations. Cache weights are estimates, separate from live heap and RSS.

In process segment statistics, `decoded_rows` counts validated wire rows including retries
after eviction. `materialized_rows` counts construction of complete rows in the view,
including repeated point hits, promotion and ordered inserts. `point_blocks` counts Bloom
probes after prefix and timestamp filtering. `point_bloom_negatives` counts those excluded
without scanning row fingerprints. These counters do not measure physical NFS operations.

## Maintenance

Each round acquires a shard lease and runs tasks until no work remains or its runtime limit is reached.
Once at least one task completes, the scheduler stops cleanly before starting another task whose estimated duration (scaled by the next lower selection's input bytes and expected local worker concurrency) plus checkpoint reserve exceeds the remaining runtime budget, and attempts checkpointing on best-effort even if a later task fails while the lease remains valid.
The scheduler publishes one complete task at a time. The [Lambda execution mode](lambda.md)
dispatches flush I/O and independent, half-open key ranges of a lower to remote workers.
In local mode, large lowers reuse the same key-range cuts across bounded local worker threads sharing a bounded scratch-disk upload pool (omitting local `fsync` on ephemeral staging SSTs that are verified in object storage by `PutObject` + `HeadObject` and deleted immediately). Local lowers also probe L0 directories to skip maximal contiguous untouched L1 runs (`>= 2 * sst_bytes`, with boundary anti-fragmentation absorption, full envelope immutability validation at publication, and per-L0 row-count conservation across bands).
The workers have no metadata connection. An unavailable worker fails its task after bounded retries.
The scheduler preserves the existing transaction and event formats.

| Task | Behavior |
| --- | --- |
| Flush | Validate, decode and sort sealed segments; merge into L0 SSTs; publish replacements |
| Lower | Merge selected L0 runs with all overlapping L1 runs; pipeline bounded S3 uploads with merge/write; publish replacements |
| Checkpoint | Write complete layout pages, then update the head to reference them |
| Retirement | Record replaced files after publication is confirmed |
| Collection plan | Report retired, in-progress and orphan files without deleting them |

Flush bounds input bytes and concurrent reads. Lower bounds selected L0 bytes; overlapping L1 input is additional and can grow with the index. Outputs split only between keys, retaining every version and tombstone. A single key can exceed `sst_bytes`. L1 runs remain disjoint; separate flushes may produce overlapping L0 runs.

Lower chooses the oldest L0 files first. The target `maintenance.lower_batch_bytes` defaults to
`lower_max_input_bytes`. Setting a smaller positive target enables one batch of lookahead. The
second batch may join only when its key envelope lies inside the first, both envelopes touch
the same L1 files, those L1 files outweigh the combined L0 input, and the combined input fits
the maximum. A single L0 larger than the maximum still makes progress alone. Selection never
waits for more files to arrive. Allow memory for all open inputs, including L1 read buffers.

Each successful lower reports `selection` with the selected L0 IDs and sizes, each file's L1
overlap count and bytes, the selected L1 IDs, total bytes per level and `joinedFiles` from the
second batch. `gapBytes` counts selected L1 files in the envelope that overlap no individual
L0 file, measured in bytes. Look up each L0 ID in the original flush event for its inclusive
key bounds. The maintenance report keeps raw keys out of logs.

The lease is renewed during execution, and each publication checks its token. A worker that loses the lease cannot publish. Outputs become visible only through a successful publication; failed rounds may leave unreferenced files. Remote workers reserve output IDs before writing them.
A separate, opt-in [collection round](lambda.md#reclamation) handles abandoned attempts
and retired inputs. Routine rounds and collection plans never delete data.

Collection plans apply `retired_grace_ms > 5000 + query_max_ms + clock_skew_ms` and
current-layout checks to recorded retirements. Missing retirement records are
backfilled with the observation time. Untracked orphans are reported and retained.
Collection preserves the metadata and event history.

## Operational limits

- Unsealed segments of failed writers remain readable but cannot be flushed or taken over. Maintenance reports stale READY and ACTIVE segments.
- Each record requires a shared-filesystem force. Queueing, preparation, eligibility waits and metadata publication contribute to write latency.
- Each growing segment from another process adds tail I/O unless a READY timing check excludes it. Random keys reduce file-range pruning and can make each lower rewrite most of L1.
- The caller owns transaction coordination and safe timestamps. Relive does not derive a commit watermark from observed data.
