# Local versioned-KV protocol

This is a single-machine prototype over shared local files. All endpoints use
HTTP/JSON on loopback, without authentication. It does not implement lakehouse
transactions or a remote serverless deployment. Responsibility belongs to the
[design contract](index-service.md).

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
| `POST /read` | `{"ts":15,"scans":[...]}` | `{"ts":15,"scans":[[...]]}` |
| `POST /stream` | Same as read | NDJSON header, entries and completion frame |
| `POST /bind` | `{"binding":"input identity"}` | Binding, shared store identity and location |
| `POST /flush` | No body | Storage statistics after flushing Memtables |
| `POST /compact` | No body | Storage statistics after merging sorted files |
| `GET /stats` | No body | Refreshed storage statistics |
| `GET /describe` | No body | Local KV capabilities and durability boundary |

`/write` accepts 1..10,000 rows and at most 8 MiB of encoded input. A row's
`ts` belongs to that row, not to the request or journal position. Validation and
immutable-version conflict checks precede append. The current local prototype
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

Ordinary results have a conservative 8 MiB aggregate limit and fail rather than
truncate. Streaming starts with `{"ts":15,"scans":N}`, then
`{"scan":i,"entry":{...}}` lines, and ends with
`{"done":true,"counts":[...]}`. Missing completion, wrong counts or trailing
frames are failures. Output runs outside the publication lock, and a disconnected
client does not poison the store. Memory candidates for the selected ranges
are captured before streaming; disk rows are not all materialized.

## Storage publication and read selection

Every instance opens the same `publish.lock` and `journal`. An OS file lock
serializes catch-up and append; a per-directory JVM lock also prevents one
handle's descriptor close from releasing another handle's POSIX locks. Lock
acquisition is bounded at five seconds.

Queued writes are grouped up to 64 MiB. Under the lock the writer refreshes
other instances' frames, validates rows, appends checksummed complete write
frames, fsyncs the journal and installs the rows. Only then does it acknowledge.
A conflict in one request does not reject unrelated queued requests. Reads take
the same lock to catch up, capture eligible Memtable candidates and pin relevant
sorted files, then release it before merging or returning results. The captured
candidates protect an in-flight read even if a subsequently arriving version
has an older timestamp. Selection time and memory grow with the selected
in-memory key range; they are not a constant-size snapshot mechanism.

Files are selected by logical-key bounds, with Bloom filters for point reads.
Each source seeks to the read timestamp for a key and skips its remaining
history. Merging the source candidates chooses the highest eligible timestamp
and applies tombstones. Acknowledged writes are therefore available to readers
on other instances after catch-up; safe source read points still belong to the
caller.

## Journal, sorted files and maintenance

The journal has a KV file-type marker. Frames carry a length, payload, SHA-256
and completion marker. Data frames contain versioned rows; layout-marker frames
name a physical layout generation. No business commit identities, receipts or
transaction files are stored. The former transaction-journal/file format is
unsupported and rejected. Start with fresh state; retained evidence uses its
matching frozen binary. There is no automatic migration or tail repair.

The checksummed layout records a covered journal byte position, storage counters
and exact file inventory. Each file has a level, byte length and logical-key
bounds that include tombstones and all versions. A layout replacement is forced
before its journal marker and obsolete-file removal. An unchanged journal
length lets the instance reuse its cached layout; explicit maintenance reloads
it even if a previous writer stopped before writing its marker.

Sorted files contain about 16 KiB blocks with row offsets and CRC32C checksums.
The checked directory stores each block's first `(key, ts)` so lookup can
binary-search by timestamp even when one key spans many blocks. A Bloom filter
covers logical keys, using 16 bits per stored-row upper bound and 11 probes
within one 512-bit block. Directories and filters remain cached while files are
open. Pinned descriptors protect local readers after unlink; this is not a
cross-host object-retention protocol.

When the active Memtable reaches its charge threshold after a group, it freezes
and a background flusher writes it outside the lock. Installation succeeds only
if it still covers the next checkpoint; otherwise its redundant output is
removed. Writers wait when two frozen Memtables are queued. Explicit flush and
pressure during catch-up flush synchronously. The per-row charge is
`192 + 2 * (key.length + nonnull value.length)` using hex-string lengths.
`-Drelive.memtable.bytes` accepts 1 KiB..256 MiB, default 4 MiB. This is not an
RSS limit: a group can cross the threshold, and requests, candidate snapshots,
files, directories and filters are additional memory.

Flushes create overlapping level-0 files. Background compaction merges level 0
and overlapping level-1 files when there are at least four level-0 files holding
one tenth of level-1 bytes, or eight level-0 files. Level-1 files have disjoint
logical-key ranges and target 256 MiB, splitting only between logical keys.
All versions of one key stay together, so a long history can exceed the target.
Outputs live under `level1/`; file placement does not implement object storage.
Compaction merges outside the lock and rechecks input membership before
publication. A losing compaction discards its outputs. Explicit compact merges
current sorted files without implicitly flushing; call flush then compact to
drain maintenance. No logical version GC or journal reclamation is implemented.

## Binding, statistics and failure

Binding is an optional setup guard, permitted on an empty store or with the
same existing binding. Its random identity identifies a shared store, not a
data row, transaction or version. It survives reopen and prevents an input from
silently reusing another input's index. It is not authentication.

Statistics report logical bytes of newly stored normalized rows, journal bytes
excluding the header, cumulative flush output, compaction reads/output,
Memtable charge/limit, live run count, frozen Memtables and write-stall time.
Compaction output includes losing publications. Counts do not describe source
commit coverage. HTTP workers default to four; `-Drelive.http.workers` overrides
that count.

Invalid requests return 400, oversized bodies 413, immutable-version/binding
conflicts 409 and storage failures 503. Unsupported endpoints return 404.
Storage errors fail the handle closed and retain diagnostics. A failed or
interrupted write may have an unknown outcome; an identical resubmission can
safely confirm its immutable versions after diagnosis. Incomplete/corrupt
journal frames are retained and block reopen. Local fsync and process-exit
tests do not certify power-loss recovery or remote durability.
