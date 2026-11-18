# Versioned-KV protocol

Instances share CFS/EFS files and COS/S3 objects. All endpoints use HTTP/JSON on
loopback, without authentication. It does not implement lakehouse transactions
or a serverless scheduler. Responsibility belongs to the
[design contract](index-service.md).

## Cloud storage configuration

Start with `java -jar relive.jar CONFIG.json PORT`. The JSON has exactly three
required fields:

```json
{
  "cfs_directory": "/mnt/cfs/relive/run-id",
  "l1_uri": "cos://your-bucket-1234567890/relive/run-id/l1",
  "runtime_config": "/path/to/SIBench/config/sibench.yaml"
}
```

Replace the paths, bucket and run identifier for the deployment. Relative file
paths resolve against `CONFIG.json`. The object URI requires a nonempty prefix;
use a dedicated prefix and CFS directory for each independent run. All instances
of one store must use the same directory and namespace. Reopen verifies the
stored endpoint, region and object namespace before opening the journal.
Existing state without this storage identity is rejected; use fresh state.

`runtime_config` is the existing SIBench runtime YAML. A `cos://` URI selects
`object_storage.cos`; `s3://` selects `object_storage.aws`. Relive reads endpoint,
region, addressing and credential environment-variable names from that owner;
do not duplicate connection values or secrets in the Relive JSON. Set the named
credentials in every process environment. The object prefix needs HEAD, GET,
PUT and DELETE access. COS also requires bucket-versioning inspection access;
startup rejects buckets where versioning is enabled or suspended. This is
checked against the actual bucket, without a runtime configuration declaration.

Mount the provider's actual CFS/EFS target before startup. Linux NFSv4 with
`hard,noac,lookupcache=none` and remote file locks is required. `nolock`, local
lock handling and `fsc` disk caching are rejected. The mount must support file
and directory fsync and atomic rename. The configured directory's parent must
already exist on that mount and be writable by the process. Startup inspects
the mount before creating state; a missing mount or local filesystem fails
instead of falling back to host storage. Mount validation does not establish
the provider's cross-host durability or lock-recovery behavior.

| Location | Contents |
| --- | --- |
| CFS/EFS directory | Journal, publication lock, layout, storage identity, optional input binding, L0 files and temporary publication/compaction files |
| COS/S3 prefix | Immutable L1 objects |
| Process memory | Memtables, candidate snapshots, file directories, Bloom filters and decoded read blocks |

L1 cache misses use range GETs; there is no local file cache or local staging
directory. Keep operational logs, reports and JVM diagnostic output on cloud
storage too when the deployment prohibits local output.

## Data model and encoding

Each stored row is `(key, ts, value)`. Keys are nonempty lowercase hexadecimal
byte strings, at most 64 KiB decoded. Values are lowercase hexadecimal bytes of
at most 64 KiB, including the empty string. An explicit JSON null value is a
logical tombstone; omitting the value is an error. Timestamps are JSON integers
in `0..9223372036854775807`. Zero is a valid stored/read timestamp.

The caller encodes namespaces and logical identity in the key. For example,
a primary key can encode `(table, index=0, PK)` and a secondary key
`(table, index, indexed_value, PK)`. Distinct rows with the same indexed value
must have distinct logical keys. Component boundaries and collation belong to
the caller; Relive compares the resulting bytes in unsigned lexicographic order.

Storage compares key ascending, then timestamp descending. This is equivalent
to an order-preserving, self-delimiting key encoding followed by big-endian
`~ts`; it is not naive concatenation of an arbitrary variable-length key and a
suffix. The current files store the three fields as framed JSON records and
include timestamps in their block-directory search keys.

A read returns the newest `ts <= read_ts` per logical key, unless it is a
tombstone. It never falls through a tombstone to an older value. Versions arrive
in any timestamp order. Rewriting the same `(key, ts)` with identical contents
is idempotent; different contents, including value/tombstone changes, conflict.
All versions are retained. Update means Put with a new timestamp; Delete means
writing a tombstone, not erasing a physical version.

## Requests and results

All fields in request records are required, including null bounds. Unknown
fields, missing fields, string/fractional timestamps and out-of-range integers
are rejected before mutation.

| Endpoint | Request | Successful response |
| --- | --- | --- |
| `POST /write` | `{"rows":[{"key":"01","ts":10,"value":"aa"}]}` | `{"rows":1}` |
| `POST /stream` | `{"ts":15,"scans":[...]}` | NDJSON header, entries and completion frame |
| `POST /bind` | `{"binding":"input identity"}` | Binding, shared store identity and location |
| `POST /flush` | No body | Storage statistics after flushing Memtables |
| `POST /compact` | No body | Storage statistics after a forced merge of all selected sorted files |
| `GET /stats` | No body | Refreshed storage statistics |
| `GET /describe` | No body | KV capabilities, shared-NFS fsync boundary, object-backed L1 and storage location |

Statistics include live L0 file count/bytes, live L1 bytes, current compaction
eligible input bytes, and this instance's background flush/compaction activity.
Eligible input bytes include overlapping L1 files and are not an additional
stored-byte total. Retired files and other instances' maintenance are excluded.
After stopping submissions and accounting for all submitted writes, flush
Memtables and observe zero memory/frozen maps,
no background activity and no eligible compaction input before reporting normal
maintenance as idle. Below-threshold L0 files can remain. These are snapshots,
not a barrier against queued requests, other writers or instances. Unknown write
outcomes from a failed replay prevent certifying a normal successful drain.
A forced `/compact` can rewrite
already stable L1 and overlap background work; measure it separately from normal
backlog drain. Its response does not certify background quiescence.

`/write` accepts 1..10,000 rows and at most 8 MiB of encoded input. A row's
`ts` belongs to that row, not to the request or journal position. Validation and
immutable-version conflict checks precede append. The implementation
publishes a request's new rows together; it provides no transaction across
requests or corresponding lakehouse data changes. Identical rows already stored
are not appended again. The ACK counts input rows, including identical repeats.

A scan is:

```json
{"lower":"01","lowerInclusive":true,"upper":"ff","upperInclusive":false,"descending":false,"limit":0}
```

Null bounds are unbounded. Equal inclusive bounds perform a point lookup.
Zero limit is unbounded; positive limits count live logical keys after version
selection. A prefix can be scanned with `[prefix, prefixSuccessor(prefix))`;
an all-0xff prefix has no finite successor and uses a null upper bound. Prefix
construction is a caller operation. Ascending/descending affect logical-key
order, not which version is selected.

A read contains 1..32 scans at one explicit timestamp and one captured storage
view. Each result entry is `{"key":"01","ts":10,"value":"aa"}`. An absent
key produces no entry. The response's outer timestamp echoes the requested read
point; it is not a watermark. There is no latest-source-state shortcut, commit
lookup, transaction overlay or server-side scan union/intersection.

The stream uses UTF-8 NDJSON with one newline-terminated frame per line.
It starts with `{"ts":15,"scans":N}`, emits `{"scan":i,"entry":{...}}` in
request scan order and each scan's logical-key order, and ends with
`{"done":true,"counts":[...]}`. Counts include a zero for each empty scan.
Clients require the complete terminal frame, matching counts and EOF.
If a read fails after the header, the server closes the stream without a
terminal frame. Output runs outside the publication lock. A disconnected
client leaves the store available. Memory candidates for the selected ranges
are captured before streaming, while file and object rows are emitted as they
are merged. The 8 MiB request limit does not limit aggregate streamed results.

## Storage publication and read selection

Every instance opens the same CFS/EFS `publish.lock` and `journal`. An NFS file lock
serializes catch-up and append; a fair per-directory JVM lock also prevents one
handle's descriptor close from releasing another handle's POSIX locks. Fairness
orders competing local waiters; it does not establish cross-process fairness
or bound an individual storage operation. The
request lock wait has a five-second deadline; it cannot interrupt an NFS system
call blocked on a hard mount. Timeout diagnostics distinguish the JVM lock from
the shared file lock. A JVM timeout includes a best-effort owner/thread-stack
snapshot taken after the deadline. `operation_hold_ms` is the sampled current
index operation's time since obtaining the JVM lock, including its file-lock
wait; it is `unknown` if no stable operation sample exists. Neither field proves
continuous ownership during the entire wait. Timeout or interruption before acquiring the lock
fails that request without poisoning the store. Background flush and compaction
keep waiting for the same publication opportunity until shutdown or a storage
failure. They do not repeat file writes or uploads while waiting, and still
validate the selected inputs under the acquired lock before publishing.

Queued writes are grouped up to 8 MiB, which bounds the publication-lock hold: every row's exact-version conflict check runs under the lock, and Bloom false positives read CFS or COS blocks. After acquiring the lock and refreshing
other instances' frames, the writer includes requests already queued during that
wait, without a batching timer. It validates rows, appends checksummed complete write
frames, fsyncs the journal and installs the rows. Only then does it acknowledge.
This ACK boundary is shared-NFS fsync, not a synchronous L1 upload. Actual
durability must be established on the selected CFS/EFS deployment.
A conflict in one request does not reject unrelated queued requests. Reads
first observe the journal length outside the state and publication locks.
Requests already admitted when a length check starts may share that result;
later arrivals require another check. This has no time-based staleness window.
If the observed bytes are already replayed, or belong to this handle's own
unacknowledged append, selection needs only the in-memory state lock; the
unacknowledged rows remain excluded until installation. Otherwise a read
takes the shared file lock to catch up. Immediately before inspecting the
journal, it records which reads have already entered this handle; those queued
reads may reuse the completed catch-up under the local lock. Later arrivals
must catch up again. A checkpoint refresh that discards the cached journal tail
also invalidates shared catch-up, including for already queued readers. These process-local admission counters never assign data
versions, change read timestamps or prove source transaction completion. Each
request still captures its own eligible Memtable candidates and pins relevant
sorted files under the local lock, then releases it before returning results. The captured
candidates protect an in-flight read even if a subsequently arriving version
has an older timestamp. Selection time and memory grow with the selected
in-memory key range; they are not a constant-size snapshot mechanism.

Files are selected by logical-key bounds, with Bloom filters for point reads.
Each source seeks to the read timestamp for a key and skips its remaining
history. Merging the source candidates chooses the highest eligible timestamp
and applies tombstones. The storage contract requires acknowledged writes to be
available to other instances after catch-up; deployment acceptance must verify
that contract across the actual mounts. Safe source read points still belong
to the caller.

## Journal, sorted files and maintenance

The journal has a `RELVJE\r\n` file-type marker, so writers that do not understand
the published end reject it before modifying state. Frames carry a length, payload, SHA-256
and completion marker. Data frames contain versioned rows; layout-marker frames
name a physical layout generation. No business commit identities, receipts or
transaction files are stored. The separate checksummed `journal.end` records
the published byte boundary. A writer forces its journal bytes, forces a new
boundary file, atomically replaces `journal.end`, and forces the directory before
applying the rows and acknowledging. This boundary is storage progress, never a
source transaction commit or a safe read timestamp.

The instance shares open directory handles across `layout`, `journal.end` and
directory synchronization to avoid repeated NFS path traversal. Each read still
opens the current metadata file; the replaced file itself is not cached. The runtime must support
`SecureDirectoryStream`, file force, atomic replacement of an existing file and
directory force; unsupported operations fail closed. Closing the instance releases
these handles. This does not change the metadata bytes or remove a synchronization
step, and it does not certify provider power-loss behavior.

Under the exclusive publication lock, recovery checks the boundary and removes
only bytes beyond it. Those bytes were never eligible for a successful ACK,
even if they contain complete frames. Missing or corrupt boundary metadata,
missing published bytes, and invalid frames within the published prefix fail
closed without guessing a repair. A boundary published before the writer loses
its response may retain that write: the caller's outcome is still unknown.
Another participant forces the directory before using a newly observed boundary,
covering a predecessor stopped between rename and directory force. Interrupted
empty-journal initialization can resume while the boundary is still eight bytes.
Stores without `journal.end`, per-file timestamp bounds, or the current journal
type are unsupported. Use fresh state and retain matching frozen binaries for
historical evidence; there is no automatic migration.
Replay uses at most 64 KiB of temporary read buffering per active refresh, under
the publication lock. Each frame still passes its length, checksum and completion
checks before application. The buffer is disposable; the shared journal remains
the recovery source.

The checksummed layout records a generation, a covered journal byte position,
storage counters and exact file inventory. Each file has a level, byte length and logical-key
bounds that include tombstones and all versions. A layout replacement is forced
before its journal marker. Refresh rejects a regressed generation or a marker
ahead of the layout. An unchanged journal
length lets the instance reuse its cached layout; explicit maintenance reloads
it even if a previous writer stopped before writing its marker.
Each live instance checks for unfinished maintenance at startup and every five
seconds on its compaction worker. It reloads durable state even without foreground
requests, recovers unpublished tails, and resumes eligible L0 compaction. Idle
journal catch-up stops at the next Memtable threshold and queues the existing
flusher while frozen-queue capacity is available. File writing stays outside the
publication lock; installation and compaction refresh metadata without replaying
an unrelated journal tail. A
lock-acquisition timeout defers this check; it never breaks another owner's lock.
Polling, catch-up and redundant competing compactions consume shared resources.
This is engine-level resumption, not a platform scheduler: work resumes only when
an instance is running with storage access. Scaling to and from zero, replacing a
failed process, and allocating compute for backlog require the deployment platform.

Sorted files contain about 16 KiB blocks with row offsets and CRC32C checksums.
Each active sorted-file writer uses a 1 MiB output buffer before the existing
final file force. Count it separately from the Memtable and read-cursor budgets;
it changes neither the stored bytes nor the publication/ACK boundary.
The checksummed directory also stores minimum and maximum timestamps over every row,
including tombstones. Exact-version conflict checks skip a file only when the
requested timestamp is outside these bounds; snapshot reads may skip a file whose
minimum timestamp exceeds their read timestamp. Bounds never prove source
transaction commitment or completeness. No historical row is discarded.

The checked directory stores each block's first `(key, ts)` so lookup can
binary-search by timestamp even when one key spans many blocks. A Bloom filter
covers logical keys, allocating 32 bits per supplied row-count estimate with 11
independently rehashed probes within one 512-bit block. Files with another
filter layout are rejected by their header. Flush uses its exact row count; split compaction
estimates from average input row length, so actual bits per row and false-positive
rates can vary. Every emitted historical key is inserted regardless of the
estimate. Directories and filters remain cached while files are
open. L1 objects are opened with HEAD and read using exact ranged GETs guarded
by the returned ETag. Object length must match the layout; responses must match
the requested range and identity. The file's directory and block checksums
remain required.

Reads capture Memtable candidates and file descriptors under the local
publication lock after a catch-up covering their admission. Already-open files
are retained there; opening cold files and fetching
their metadata happen outside it. Published files remain available even after
compaction replaces the layout, including files captured but not yet opened.
An opened read file joins the handle's metadata cache only when the local lock
is immediately available and that handle's layout still names it. Otherwise the
reader owns and closes it. This avoids holding publication through cold-read
I/O without changing the captured historical view. Write conflict checks,
journal catch-up and synchronous flush can still perform I/O under the lock.

Uploads read their CFS staging file through an 8 MiB MD5 buffer, followed by
a fresh 8 MiB buffered stream for each SDK content pass. Budget this memory per
active pass, in addition to SDK buffers and other engine state. Streams begin at byte
zero and previous streams are closed before replacement. The file length,
MD5, SDK checksums, conditional publication headers and post-upload HEAD checks
remain required. No upload-sized memory copy or new retry policy is introduced.

Each active file cursor retains at most two decoded blocks to avoid refetching
adjacent history boundaries. Blocks are roughly 16 KiB but a large row can exceed
that target up to the existing validated block-length limit. This memory is
per cursor/input, in addition to cached directories and filters; multiply it by
active readers and selected files when budgeting the heap. Query cursors add no
prefetch. Complete sequential cursors used by compaction additionally coalesce
adjacent whole blocks into at most 8 MiB per input cursor. A single block larger
than that window is read directly under the existing block-length limit. Every
consumed block still passes its checksum and directory checks. Windows never
include a partial block or duplicate bytes between consecutive ranges. All
cursor memory is discarded with the cursor and is never a recovery source or
a disk copy.

Each store also keeps validated immutable block bytes in a process-memory LRU.
`-Drelive.block.cache.bytes` sets its charge limit to 0..64 MiB, default 8 MiB;
zero disables admission. Charge is the encoded byte-array length plus 128 bytes
per entry, not a measurement of total JVM heap. Active cursors can retain evicted
arrays and their own decoded offsets, so their budget remains additional.
Cache identity is unique to one opened immutable file: another file or a reopened
handle cannot accidentally reuse its blocks. Entries enter only after block
checksum, offsets and directory agreement pass; hits retain those checks.
Eviction and a fresh instance read the authoritative CFS/COS file. Complete-file
compaction cursors bypass both lookup and admission, protecting query working
sets from compaction traffic. No disk copy, publication change or source-version
mapping is introduced. Closing the store releases cached entries.

When the active Memtable reaches its charge threshold after a group, it freezes
and a background flusher writes it outside the lock. Installation succeeds only
if it still covers the next checkpoint; otherwise its redundant output is
removed. Writers wait when two frozen Memtables are queued. Explicit flush and
pressure during foreground or startup catch-up still flush synchronously;
they can hold publication while writing files. The per-row charge is
`192 + 2 * (key.length + nonnull value.length)` using hex-string lengths.
`-Drelive.memtable.bytes` accepts 1 KiB..256 MiB, default 4 MiB. This is not an
RSS limit: a group can cross the threshold, and requests, candidate snapshots,
files, directories and filters are additional memory.

Flushes create overlapping level-0 files. Background compaction merges level 0
and overlapping level-1 files when there are at least four level-0 files holding
one tenth of level-1 bytes, or eight level-0 files. Level-1 files have disjoint
logical-key ranges and target 256 MiB, splitting only between logical keys.
All versions of one key stay together, so a long history can exceed the target.
Compaction writes temporary output on CFS/EFS, then uploads each complete file
to its immutable UUID object name in COS/S3. Successful PUT and a matching HEAD
must precede layout publication. Uploads request overwrite protection
(`x-cos-forbid-overwrite` for COS, `If-None-Match` for S3). Every publisher of one
object namespace must use the same CFS directory: exclusive staging-file creation
reserves the name until upload verification completes. Deployment checks must
prove this exclusion between processes and rejection of an already existing
object name. The COS header alone is not a concurrent-create compare-and-swap;
independent CFS directories sharing an object prefix are unsupported.
Successful uploads release their CFS staging files; errors retain
diagnostic state and never publish an incomplete inventory.
Uploads include Content-MD5, computed by reading the CFS staging file once,
and use a single PUT. Output above 5 GB (5,000,000,000 bytes) is rejected
before upload; there is no multipart path. A single key whose retained history
exceeds this limit therefore fails compaction and retains its CFS staging file.
PUT has a five-minute SDK attempt timeout and a ten-minute total API timeout;
metadata and range requests keep the one-minute/three-minute budgets. This
allows large CFS-backed uploads to run during foreground I/O without adding
retries or changing publication checks. An upload timeout still has an unknown
outcome and stops the affected instance; an object found later is not implicitly
published. CFS checksum reads and uninterruptible NFS calls are outside a hard
wall-clock guarantee, so orchestration also bounds maintenance and teardown.

Compaction merges outside the lock and rechecks input membership before
publication. Each round is split at the selected level-1 files' lower bounds
into key ranges, which are merged by up to four concurrent workers. A range
contains whole keys, every level-0 version in that range and at most one
level-1 input, so outputs remain disjoint. All outputs are still published by
one layout replacement. Before taking the lock, the compactor opens its outputs
(HEAD, directory and Bloom filter) and installs them in the instance's open-file
cache after publication. Write conflict checks then do not open new objects under
the lock. Another instance opens files published by others on first use under its lock.
Memory for compaction cursors is up to four times
the number of level-0 inputs plus one, multiplied by the 8 MiB window. A failing range stops the
others at their next output file and fails the round. A losing compaction deletes
only its unpublished outputs. Explicit compaction selects the current sorted
files. To include current Memtable data in that selection, flush first. See
[maintenance statistics](#requests-and-results) for observing background idle.

Published L0 files and L1 objects displaced by compaction are retained: NFS
unlink semantics and open object handles do not protect later reads from other
clients. No online file GC, logical version GC or journal reclamation is
implemented. Storage consumption includes retired files and failed outputs,
not only the live inventory. Stop every instance before explicitly deleting an
entire run's CFS directory and dedicated object prefix; do not delete individual
retired files while readers or maintenance may still hold an old view.

## Binding, statistics and failure

Binding is an optional setup guard, permitted on an empty store or with the
same existing binding. Its random identity identifies a shared store, not a
data row, transaction or version. It survives reopen and prevents an input from
silently reusing another input's index. It is not authentication.

The description's `location` includes the CFS directory, object endpoint, region
and object namespace, never credential values. SIBench carries it in service
metadata so replay reports identify storage rather than only a loopback address.

Statistics report logical bytes of newly stored normalized rows, journal bytes
excluding the header, cumulative flush output, compaction reads/output,
Memtable charge/limit, live run count, frozen Memtables and write-stall time.
Compaction reads/output in the shared layout count accepted publications.
`supersededCompactionReadBytes` and `supersededCompactionWriteBytes` separately
count completed losing work in this instance; sum these across participants for
cost accounting. They reset on reopen, and interrupted or unsampled work remains
a lower bound. Losing compaction does not republish an unchanged layout merely
to persist telemetry. Counts do not describe source commit coverage.
Data requests (`/write`, `/stream`, `/bind`, `/flush`, `/compact`) run on
HTTP data workers, four by default (`-Drelive.http.workers` overrides that count),
with 4,096 queued requests. A full data queue returns 503 without executing the request.
`/write` releases its HTTP data worker after enqueueing the write. The server
tracks the storage completion even after a client disconnects.
`/stats` and `/describe` run on two separate control workers, so observers never
queue behind data requests. Stats still waits for the publication lock under the
normal five-second limit.

`objectStorage` contains process-local SDK calls, attempts, retries, failed calls,
API response time and calls grouped by operation. API response time for streaming
GETs ends before the caller consumes the body. `rangePayloadBytes` counts only
fully validated range bodies; `uploadedObjectBytes` counts successful PUT object
sizes before HEAD verification. Neither is a wire-byte or provider-billed counter:
failed/partial bodies, retry payloads and transport overhead are excluded. These
counters reset on reopen and must be summed across participating processes;
they are not shared journal statistics. SDK retries retain their existing policy.

`blockCache` reports this instance's limit/charge, entry count, hits, misses and
evictions. Hits/misses count shared-cache lookups, excluding the cursor's own two
blocks and complete-file compaction reads. They include both CFS and COS files;
use actual storage counters to measure saved remote I/O. These statistics reset
with the instance and do not represent cross-instance cache contents.

Invalid requests return 400, oversized bodies 413, immutable-version/binding
conflicts 409 and storage failures 503. Unsupported endpoints return 404.
Storage errors fail the handle closed; pre-acquisition lock contention is not a
storage failure. No failed client request is automatically retried. The first
storage exception is retained and
written once to stderr; later failed-state errors do not replace it. Keep server
logs with the run. A failed or
interrupted write may have an unknown outcome; an identical resubmission can
safely confirm its immutable versions after diagnosis. Corrupt published
journal data is retained and blocks reopen; only the unpublished suffix is
automatically removed as described above. Process pause/termination is supported
under exclusive-lock ownership, atomic same-filesystem rename and successful
file/directory force guarantees. A paused owner may delay other requests; it is
not fenced merely because a timeout elapsed. Cross-host lease revocation,
network partitions that permit a stale owner to write, storage rollback and
power loss are not certified by the process-loss checks. Hard NFS I/O may outlast
application deadlines. Unit tests use test-only local
filesystem and loopback S3 substitutes. They do not certify CFS/EFS/COS/S3
durability, cross-host lock recovery, fencing or power-loss recovery.
