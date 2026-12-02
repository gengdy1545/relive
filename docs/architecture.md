# Architecture

Relive has no long-running server. Embedded clients write and read; a separately packaged maintenance job runs one round at a time on short-lived compute. They share durable state only:

| Participant | Runs where | Does |
| --- | --- | --- |
| Client | Inside each caller process | Prepares, activates, appends to and seals its own segments; reads every layer |
| Maintenance job | Short-lived compute, started by a scheduler | Turns sealed segments into SSTs, lowers SSTs to object storage, writes layout checkpoints, then exits |
| Storage | CFS/EFS (NFSv4), object storage, a DynamoDB table | Segments and level-0 SSTs; level-1 SSTs; catalog and layouts |

```mermaid
flowchart LR
    C1[Client] -->|append + fsync| S[(CFS/EFS: segments, L0 SSTs)]
    C2[Client] -->|append + fsync| S
    C1 -->|ready, rotate, seal| D[(DynamoDB: catalog, layout events, checkpoints, lease)]
    C1 -.->|layout| D
    C1 -.->|tail reads, SSTs| S
    C1 -.->|L1 ranges| O[(Object storage: L1 SSTs)]
    M[Maintenance job] -->|L0 SSTs| S
    M -->|L1 SSTs| O
    M -->|guarded publication| D
```

Data moves `client segment → sealed segment → level-0 SST on CFS → level-1 SST in object storage`. An active segment is a durable, queryable layer: new data does not wait for an SST.

## Data model

An index is a set of shards named in its catalog; the caller routes each operation to one shard. An entry is `(key, ts, value)`; keys and values are opaque bytes and a null value is a tombstone. A version `(key, ts)` holds one value. A read at `ts` returns, per key, the newest version at or below `ts`, and omits keys whose newest version is a tombstone. Timestamps, transaction outcomes and safe read points belong to the caller.

Any number of processes may initialize an index at once, without coordinating. Each one that finds no catalog creates a storage directory under a new storage identity, sets the shard heads to generation zero where they are absent or still zero, and publishes its catalog with a conditional write. Exactly one catalog is published. The others read it, remove their own empty directories and check their configured shards against it. An initializer that cannot tell whether its catalog was published retries with the same identity, up to three attempts; if the outcome is still unknown, it keeps the directory and fails.

## Layout

Each shard has an append-only log of layout events in the metadata table. The log's length is the shard's layout generation. A segment is in one of three states:

| State | Meaning | Reads | Maintenance |
| --- | --- | --- | --- |
| READY | Created, forced and registered; never appended to | Skipped; the file is not opened | Reported when stale |
| ACTIVE | Its writer may append | Validated prefix plus a fresh tail | Reported when stale |
| SEALED | Final length and statistics fixed | Read up to the final length | Flush input |

A flush removes sealed segments from the layout (they are retired); their files remain for readers of older layouts. Events are:

- `ready`: a new, forced segment file joins as READY;
- `rotate`: one writer seals its listed segments and activates one of its READY segments, atomically;
- `seal`: one writer seals its listed segments, as when it closes;
- `flush`: sealed segments are replaced by level-0 SSTs;
- `lower`: level-0 SSTs and the level-1 SSTs they overlap are replaced by nonoverlapping level-1 SSTs.

Appending an event is one conditional transaction on the shard head that also inserts a marker of the event's ID; a maintenance publication also checks its lease token. An event therefore enters the log at most once, even when an attempt with an unknown outcome lands after its retry. A publisher appends an event only after checking that it still applies to a fresh layout, at that layout's generation; every reader checks each event again as it applies it, and an event that contradicts its layout makes the history invalid. A segment's growth is not an event, and no ordinary append touches the metadata table. The maintenance job writes paged checkpoints so a reader loads the newest checkpoint plus later events.

## Write

A client keeps, per shard it writes to, one ACTIVE segment that takes appends and one READY spare. A write encodes its rows outside any lock and joins the shard writer's queue. One writing thread at a time, the leader, takes the oldest queued writes that fit one record (10,000 rows, `max_record_bytes`), appends them as one record with a positional write and forces it with `fdatasync` (`FileChannel.force(false)`; on NFS one `WRITE` with `FILE_SYNC` or a `COMMIT`). Writes that arrive meanwhile wait for the next record, which therefore takes everything queued during a force (group commit); the leader never waits for more writes to arrive, and a write that finds the writer idle goes alone. Once the force succeeds, the writer publishes the record's end as the segment's durable end to readers in its process, then returns to every write of the record. A failed write or force publishes nothing. Records of one segment are serialized: a record is written only after its predecessor is durable, and a force error reaches exactly the writes of its record. At most `max_record_bytes` of encoded rows wait in the queue beyond the record being written.

A spare is prepared in the background on a small process-wide pool: the client creates the file, forces it and its directory, keeps it open and publishes `ready`. When the active segment reaches `segment_bytes`, or a write or `fsync` fails, the segment stops taking appends at its last durable length and the request that caused it returns. The next append, or a background task if none arrives, publishes one `rotate` that seals the segment and activates the spare, and only then appends to the spare; a new spare is prepared right away. If no spare is ready, the rotation waits for one up to `prepare_timeout_ms`. A rotation keeps its identity and spare until the log confirms it, so an unavailable or ambiguous publication fails the waiting request without writing and is retried, never applied twice. Closing a client seals its active segment and unused spares in one `seal` event.

Contract:

- A write returns the shard's dependency: the storage identity, index, shard and the generation of the confirmed `rotate` that activated the segment holding it. A layout of at least that generation lists the segment, or the SSTs that replaced it.
- A write of 1–10,000 rows is all or nothing, also when it shares its record: a record is visible entirely or not at all, and it never splits a write. A write whose append failed has an unknown outcome: some reads may see it, and it disappears once its abandoned segment is sealed. The writes that shared its record share that outcome; writes acknowledged before it are unaffected. A write that failed before its append, because no spare or rotation was available, wrote nothing, and neither did the others of its record. The caller repeats a failed write with the same values, which is safe, before relying on it.
- There are no request IDs. Repeated copies of a version are deduplicated by readers and by maintenance.
- Differing values of one version within a request are rejected at once. Across requests they are detected asynchronously: a read that meets differing copies fails, and maintenance refuses to publish them. Callers that require a version to be written once must ensure it themselves.
- `bind` records the index's input identity once in the catalog and rejects a different one.

## Read

A read names its consistency:

| Consistency | Layout | Active segment tails | Sees |
| --- | --- | --- | --- |
| `fresh` (default) | From a head read that began after the read was issued | Ends sampled after the read was issued | Every write acknowledged before the read was issued |
| `after(dependency)` | A cached layout of at least the dependency's generation and at most `layout_max_age_ms` old, else a head read issued now | As `fresh` | Every write whose dependency it names, and every write acknowledged before it in a segment its layout lists |
| `observed(staleness)` | A cached layout at most `min(staleness, layout_max_age_ms)` old | One bound per segment from what this host already knows, never extended during the read | A prefix of complete records of each listed file; it may miss acknowledged writes and segments activated after its layout |

The layout comes from the process's layout cache. Clients of one process that read the same metadata location, index, storage identity and shard share one entry. An entry holds one complete layout and the start time of the head read that established it. A refresh reads the head H and applies the contiguous events after its layout up to H. When the log no longer holds those events, or the layout is far behind the head's checkpoint, it loads that checkpoint and the events after it instead. Only then does it replace the entry, in one step. A refresh that ends with an older generation than the installed one is discarded. A query keeps the layout it took, so a replacement never changes a running query. One refresh runs per entry at a time, with at most one queued behind it, and no lock is held across a metadata request. A layout's age counts from the start of its head read, never from when its events or checkpoint arrived; a layout this process published by a conditional append counts from the start of that append. Periodic refreshes, every `layout_refresh_ms` with ±20% jitter, are optional and stop when the entry's last client closes. Shared layouts are bounded by `layout_cache_bytes` (1 GiB by default); beyond it, the least recently used entries drop their layouts and rebuild them on next use.

A `fresh` read joins only a refresh that started after it was issued. An `after` or `observed` read takes the cached layout while it meets its age limit and dependency; once the layout is older than half the limit, the read also starts one background refresh, unless one is running, and does not wait for it, and a failed background refresh fails no read. A read whose limit the layout exceeds, or whose dependency it does not cover, waits for a refresh started after it and fails if that refresh fails, so no read takes a layout older than `layout_max_age_ms`. With `layout_cache: client` each client keeps its own layout and every read takes one from a head read issued after it; an `after` read still checks its dependency, and an `observed` read still bounds its tails as below.

From that layout's descriptors the read then chooses, per scan, the files that may hold its rows ([file pruning](#file-pruning)); it opens no other file. For each active segment it fixes a bound, the end of the prefix it reads, and ignores records that start after it, also when another query decodes them meanwhile:

- **Writer in this process**: the durable end the writer published, sampled after the read was issued, read through the page cache. Every record within it is complete and forced, so a record that fails there is corruption.
- **Writer elsewhere** (`fresh`, `after`): an uncached read from the decoded end, issued after the read was issued, up to the server's end of file. With the native library it reads exactly that range in 1 MiB requests; without it, Java `O_DIRECT` reads aligned to the mount's block size, which on NFS is `wsize`. Concurrent queries of one segment share one such read that started after each of them.
- **Writer elsewhere** (`observed`): the bound is fixed before any byte is decoded. With the native library it is the file size this host caches (`statx(STATX_SIZE)` with `AT_STATX_SYNC_AS_STAT`, which revalidates only expired attributes); without it, the end of a read through the page cache, which stops where this host's view of the file ends. The bytes below the bound come from the page cache. Bytes that do not parse within it, or a read shorter than it, are read again uncached by the next refresh, up to that refresh's own bound; a failing record that a valid successor proves forced is re-read uncached at once within the same bound. Concurrent observed queries of one segment share the read in progress, even one that started before them.
- **Writer in another process of this host on the same mount superblock**, with `same_mount: page_cache` and the native library: the cached size and page cache as for `observed`, which on one superblock already include every acknowledged write. This avoids uncached reads of the writer's file, which make the writer's next buffered write wait (`inode_dio_wait`). Writers tag their segments' owner with the host's boot ID and the superblock's device number to make this recognizable.

With `tail_reads: uncached`, every active and sealed segment is read with block-aligned Java `O_DIRECT` reads, and writers do not publish durable ends to readers in their process.

Sealed segments are read up to their final lengths, through the page cache when this process wrote them and uncached otherwise, reusing what was already validated. Finally the read merges segments, level-0 and level-1 SSTs: level-1 runs do not overlap, so a range scan opens the next one only when it reaches it. Any unavailable source fails the read rather than returning a partial result. A read that runs longer than `query_max_ms` fails.

Why a `fresh` read sees every write acknowledged before it started:

1. A write is acknowledged after its force succeeds, in a segment whose activation was in the log before its first append.
2. The read's layout comes from a head read issued afterwards, so it lists that segment as ACTIVE or SEALED, or the SSTs that replaced it.
3. The segment's bound covers the write: a writer in the process published its durable end before acknowledging; an uncached read issued afterwards reads to the server's end of file; on one superblock the cached size and pages include every completed write; a sealed segment's final length includes the write.

An `after` read replaces step 2 by the dependency: its layout has at least the activation's generation. The argument assumes that the NFS server serves a read issued after a successful `COMMIT` with that data. On another mount, a cached file size can lag the server by up to the attribute cache timeout (`acregmax`, 60 s by default), so only `observed` reads use it there. A layout shows where data is, not what was acknowledged: a dependency proves that a layout lists a segment, not that some timestamp is complete across segments, and no read derives a safe read point from the timestamps it saw.

An `observed` read gives up step 2 and, for writers elsewhere, step 3: its layout may predate the segment's activation, and its bound is what this host caches, which on another mount can lag the server.

Callers supply dependencies; Relive never derives them. A caller merges the dependencies of the writes a read depends on with `Dependency.max`, separately per storage, index and shard, and names that state only after every one of those writes was acknowledged. A read naming another storage, index or shard is rejected; one naming a generation the shard never reached fails after one head read. `ReliveClient.check` applies the same checks to a dependency without reading data, for callers that answer a read another way.

A write whose force failed leaves complete bytes after the durable end until its segment is sealed at that end. Readers in the writer's process never read them. A reader elsewhere can read them until the seal is published, and a reader of an older layout, which lists the segment as ACTIVE, until it learns the final length; the write's outcome is unknown, as the write contract states. An `observed` reader can hold such a layout for up to its age limit after the seal. Once a reader's process learns the final length, the shared view drops the bytes after it, also from reads still running on an older layout.

Records are validated from the last record boundary on, regardless of the file size:

- A record with missing bytes stops the scan; the next read resumes at its start.
- A record that fails its checksum or length with no valid record after it is treated the same way: it may still be arriving, or it belongs to an unacknowledged failed write. Within a local writer's durable end it is corruption.
- A failing record was forced if a valid record follows it, directly or after further failing records, or if more bytes follow than one record can hold. A record is written only after its predecessor is durable. Such a record is re-read once uncached, which tolerates a read that raced its arrival or a stale cached page, and is then reported as corruption.
- In a sealed segment, every record within the final length must be valid. Bytes after the final length are ignored.

Clients in a process share one cache of open files, decoded segment prefixes and SST blocks, bounded by the largest `read_cache_bytes` among them. Seven eighths of the budget may hold open resources (decoded segments, SST directories and Bloom filters); SST blocks take what resources leave, and at least one eighth. Idle resources are evicted sealed and SST ones first, then active segments, least recently used first; resources pinned by running queries are not evicted, so the cache can exceed its budget while queries hold them, and the cache reports by how much, for how long and why. An evicted segment is decoded again from its header on its next use, and the cache counts such rebuilds. No cache lock is held across file or object I/O; concurrent opens of one file, and concurrent misses of one block, share one read. Opening an SST reads its footer and directory from the end of the file in one or two requests; a cursor moving through consecutive blocks fetches up to `read_ahead_bytes` of them with one request.

### File pruning

A file is excluded from a scan only when its descriptor proves it holds no row the scan can return: its key bounds are disjoint from the scan's range, or its smallest timestamp is above the read timestamp. A file whose versions are all older than the read timestamp may hold the visible version, so it stays. A missing key bound excludes nothing on its side.

| State | What may exclude it |
| --- | --- |
| READY | Never read |
| ACTIVE | Nothing: its writer appends without changing the layout, so nothing observed before the read bounds it, not even the key range of an older layout. Every read reads its tail |
| SEALED | Key bounds and smallest timestamp of the records within its final length, published by the `rotate` or `seal` that sealed it |
| Level-0 or level-1 SST | Key bounds and smallest timestamp of every stored version, published by the `flush` or `lower` that made it |

Point reads then visit their SST candidates newest first, skip a file whose Bloom filter rejects the key, and stop once no remaining file can hold a newer version.

Each layout carries a lookup structure over its files, built on first use and dropped with the layout, so a read never combines files or statistics of two generations: level-1 runs are disjoint and found by binary search, while sealed segments and level-0 runs may overlap and are found through an interval tree. The structure is derived from a layout the read already obtained; it does not decide whether a layout is current, which remains the strong head read's job.

Statistics are checked whenever their file is read: a sealed segment's key bounds and timestamps against its records, an SST's row count, timestamps and first key against its directory, and every statistic of a flush input against its records. A disagreement fails the read or the flush like corruption. A wrong statistic that excludes a file cannot be noticed by the reads it excludes.

## Maintenance

`runOnce` takes each shard's maintenance lease and repeats bounded tasks until no work remains or the round's time limit is reached:

- **Flush**: once enough sealed segments, bytes or waiting time accumulate, fix a batch of sealed segments from one layout. Read, check, decode and sort the batch concurrently, at most `flush_concurrency` files and `flush_read_bytes` of undecoded input at once. Split it at shared keys into ranges that are merged, deduplicated and written as level-0 SSTs of about `sst_bytes` concurrently. Then publish `flush`.
- **Lower**: once enough level-0 runs or bytes accumulate, merge the oldest level-0 runs, at most `lower_max_input_bytes` of them and at least one, with every level-1 run they overlap. Upload the nonoverlapping outputs to object storage, then publish `lower`. Versions are immutable, so any subset of level 0 can be lowered. The limit counts level 0 only: each lower rewrites the level-1 runs it overlaps, so a batch that shrank as level 1 grew would rewrite level 1 once per small batch.
- **Checkpoint**: after enough events, write the current layout as checkpoint pages.
- **Retirement record**: after a confirmed `flush` or `lower`, record the files it replaced with a time taken after the confirmation, so no earlier than the event's landing.
- **Collection plan** (`--plan-collection`): list the storage directory, then take a fresh layout, and report which files a collector could delete and why. It records retirements that publishers left out, dated at planning time. It deletes nothing.

A replaced file may be deleted once its retirement is older than `retired_grace_ms` (G), which the configuration requires to exceed `layout_max_age_ms` (A) + `query_max_ms` (Q) + `clock_skew_ms` (ε). A layout that lists the file began its head read before the replacement landed. A read starts on such a layout at most A later, and it completes only if it ends within Q of its start: it checks its deadline after loading segments, before opening each SST, every 256 rows of a range scan and before it returns. So every file read of a read that completes happens less than A + Q after the landing, and the recorder's and planner's clocks differ by at most ε. A read that ends late, or finds a file missing, fails; rows it streamed before failing are not a result. Ages are measured with the monotonic clock, which on Linux does not advance while the host is suspended; the bound does not cover suspended hosts. The plan lists files of the directory that neither the layout nor a retirement names as in progress while younger than the maintenance runtime or the spare preparation timeout, and as orphans afterwards; orphans are never eligible. Level-1 objects are not listed, only their retirements. Events, markers and checkpoints are counted, not reclaimed: a reader further behind than a removed event loads the checkpoint, a marker must outlive every retry of its event, and a checkpoint is not a reader's lease.

Outputs of one flush or lower cover disjoint, consecutive key ranges. All versions of a key, tombstones included, stay in one output, which may therefore exceed `sst_bytes`. Outputs of different flushes may overlap one another; a lower always merges every level-1 run that overlaps its level-0 inputs, so level 1 stays disjoint.

The lease is renewed while a round runs. A publication carries the lease token, so a round that lost its lease publishes nothing, even if it keeps running. A publication re-reads the layout after contention and keeps concurrent preparations, rotations and seals. A round that finds a busy shard or no work leaves it unchanged. The round reports ready, active, sealed and stale segments, level sizes and its tasks with their phase durations.

## Guarantees and limits

- An acknowledged write survives client loss. Every `fresh` read issued after the acknowledgement sees it, and so does every `after` read whose dependency covers it.
- An `observed` read may miss an acknowledged write, and sees it eventually once reads continue: its layout is at most `layout_max_age_ms` old, and on NFS each query's size lookup revalidates the attributes once they are older than the mount's attribute cache timeout, so a reader on another mount catches up within about `acregmax` (60 s by default) of the write. Progress is driven by queries; there is no background tail refresh.
- Segments, SSTs and objects are never deleted: replaced inputs, abandoned segments and outputs of failed rounds stay on storage. Readers of older layouts therefore keep working. Maintenance records retirements and can plan a collection; deletion is not implemented.
- A segment whose writer stops without sealing stays active and is read by every query; it is never flushed. Its unused spare stays READY and is never read. Maintenance reports both as stale.
- Each record costs one `fsync` round trip on the shared filesystem; a segment writes one record at a time, and the writes that queue during a force share the next one. A write therefore waits up to two round trips, and a segment's throughput grows with the writes its callers keep in flight. Each rotation costs one metadata publication in the append path; preparing the spare costs one more outside it.
- A lower rewrites every level-1 run its level-0 batch overlaps. When keys arrive in random order, every level-0 run overlaps all of level 1, so the level-1 bytes rewritten per byte of new data are about level 1's size divided by the batch size; with one level 1, this grows with the data the index holds.
- A `fresh` read costs one head read, shared with concurrent reads of the process, plus one query for events its layout has not applied, and one uncached tail read per active segment written by another process; segments written in the process cost no request. An `after` or `observed` read whose layout is cached costs no metadata request in its path; past half its age limit it starts one refresh in the background. An `observed` read of a segment written elsewhere costs one attribute lookup (served from the attribute cache until it expires) plus a page-cache read of new bytes. Reads of sealed segments that are not yet decoded in the process come on top. Key bounds exclude little when keys arrive in random order, or when a few writes land far from the rest: such segments and level-0 SSTs span nearly the whole key space, and only level 1, timestamps and Bloom filters narrow a read.
- On the host of a segment's writer, an uncached read of that segment makes the writer's next buffered write wait for it. Readers in the writer's process never read its segments uncached; readers in other processes do unless `same_mount: page_cache` applies. A dead writer's segments, read by a process on a superblock that reused its device number, are taken at their cached size, which can lag by the attribute cache timeout; `same_mount` stays off by default for this reason. Enable it only as a deployment decision for readers that share one NFS client cache with the writers: the same host is not enough, since a `nosharecache` mount of the same export has its own superblock and cache, and its readers keep the uncached path.
- Without the native library, uncached reads are Java `O_DIRECT` reads aligned to the mount's block size, which on NFS is `wsize` (often 1 MiB); mounting with `bsize=4096` keeps them small. `observed` reads then take their bounds from buffered reads instead of cached sizes.
