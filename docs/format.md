# Storage format

All integers are big-endian. Keys and values are opaque bytes; the client API carries them as lowercase hex strings. A key is nonempty. The catalog names only the index identity and its shards.

## Files

```
<cfs_root>/<storage_id>/<segment_id>.seg       segments
<cfs_root>/<storage_id>/<file_id>.sst          level-0 SSTs
<prefix>/<storage_id>/<file_id>.sst            level-1 SSTs in object storage
```

`storage_id` comes from the catalog; segment and file IDs are random UUIDs named in layout events. Files are created with `CREATE_NEW`; SSTs and objects are complete before they are referenced and never change.

## Row

```
int32 key length (1..65536), key bytes, int64 ts (>= 0), int32 value length (-1 for a tombstone, else 0..65536), value bytes
```

## Segment

```
magic "RELVSEG\n"
record*           int32 length L (1..8 MiB), payload (L bytes), int32 CRC32C over the length field and payload
payload           int32 row count N (1..10000), then N rows
```

One record holds the rows of one or more whole write requests of one writer, which the writer forced together; a request never spans records. A client may configure a lower record limit (`max_record_bytes`). A segment's valid content ends at a record boundary: for an active segment, at the last complete record; for a sealed segment, exactly at the final length named in the `rotate` or `seal` event that sealed it. Bytes after the final length are not part of the segment. A segment not yet activated holds only the magic; an older cached layout may still label a growing file READY. Record and segment identities, owners and lifetimes live in the layout, not in the file.

## SST

```
magic "RELVTSC\n"
block*            rows, then one int32 offset per row, int32 row count, then CRC32C of the block
directory         int32 block count
                  per block: int64 offset, int32 length, int32 rows, first key (int32 length + UTF-8 hex), int64 first ts
                  int64 min ts, int64 max ts
                  int32 Bloom words, int64 words
footer            int64 directory offset, int32 directory length, int32 CRC32C(directory), magic
```

Rows are sorted by key ascending, then timestamp descending, with no duplicate `(key, ts)`; each row is an int32 length followed by the row encoding. A block closes at 16 KiB. Blocks are contiguous from offset 8, so consecutive blocks form one byte range. The Bloom filter holds keys at 32 bits per key with 11 probes in 512-bit blocks; the key hash is FNV-1a over the key's hex characters with a murmur3 finalizer. Readers check the footer magic and the directory checksum on every open, and the header magic whenever they read block 0 or the whole file.

## Metadata table

One DynamoDB table with string partition key `pk` and sort key `sk`; `ns` is the configured namespace. Every read is strongly consistent.

| Item | `pk` | `sk` | Attributes |
| --- | --- | --- | --- |
| Catalog | `ns#index` | `catalog` | `storage_id`, `shards` (list), optional `binding` |
| Head | `ns#index#shard` | `head` | `generation`, `checkpoint`, and `checkpoint_id` once a checkpoint exists |
| Event | `ns#index#shard` | `event#` + generation, 19 digits | `generation`, `id`, `body` (JSON) |
| Event marker | `ns#index#shard` | `id#` + event ID | `generation` |
| Checkpoint page | `ns#index#shard` | `checkpoint#` + generation (19 digits) + `#` + writer ID + `#` + page (4 digits) | `body` (JSON lines); page 0 also `pages` |
| Maintenance lease | `ns#index#shard` | `maintenance` | `owner`, `expires_at` (ms), `token` |
| Retirement | `ns#index#shard` | `retired#` + generation, 19 digits | `generation`, `id` (the event's ID), `files` (list), `confirmed_at` (ms), `backfilled` (bool) |

A retirement lists the files that the `flush` or `lower` at its generation replaced, as `segment:ID`, `l0:ID` or `l1:ID`. `confirmed_at` is wall-clock time on the recorder's clock, taken after the publication was confirmed or, for a record a collection plan wrote for an event without one (`backfilled`), after the head read that included the event; it is never earlier than the landing. A retirement is written once, conditioned on absence; a retry returns the stored record.

Initialization sets every head to generation 0 before it writes the catalog. Events of a shard are contiguous from 1 to its `generation`. Appending event `g+1` is one transaction with these parts: the head update conditioned on `generation = g`, and the event and marker inserts conditioned on absence. A maintenance publication adds a condition that the lease has the publisher's owner and token. Each checkpoint writer uses its own page keys. The head names a writer's pages, by `checkpoint` and `checkpoint_id`, only after all of them exist.

Event bodies, each with a unique `id` (UUID) and a millisecond `at`:

| `type` | Fields | Effect |
| --- | --- | --- |
| `ready` | `segment`, `owner` | A created and forced segment joins as READY |
| `rotate` | `owner`, `sealed` (list), `activated` (segment) | Seals the listed segments and activates one READY segment, atomically |
| `seal` | `owner`, `sealed` (list) | Seals the listed segments |
| `flush` | `task`, `segments`, `outputs` (runs) | Replaces SEALED segments by level-0 runs |
| `lower` | `task`, `level0`, `level1` (replaced run IDs), `outputs` (runs) | Replaces runs by nonoverlapping level-1 runs |

A sealed entry is `segment`, `length` (final length, at least 8), `rows`, `minTs`, `maxTs`, `lower`, `upper`. Its statistics cover every record within the final length and nothing after it:

- `rows` counts the row copies stored in those records, tombstones and copies repeated by replayed requests included. It is not a count of distinct versions or of live keys.
- `minTs` and `maxTs` bound the timestamps of those rows.
- `lower` and `upper` are the smallest and largest of their keys, as inclusive hex. A bound whose key is longer than 1 KiB (2,048 hex characters) is `null`: it is represented as null, never shortened. A `null` bound leaves that side unbounded; both fields are required.

An `owner` is `client-` + a random UUID, followed by `@` + the writer host's boot ID + `:` + the hexadecimal device number of the superblock holding the segment, when the writer could read both. Readers on the same superblock may then read the owner's growing segments through the page cache (`same_mount: page_cache`); other readers treat the owner as opaque.

READY confirmation starts a writer-local monotonic wait of 5,200 ms before activation; `readyAt` is display-only and does not establish eligibility. Readers may retain a layout for 5,000 ms and therefore read READY and ACTIVE entries as growing segments. The reader and writer switches are fixed for the index implementation; there is no stored protocol version, so an index and its clients must come from the same build.

A sealed entry without rows has length 8, timestamps 0 and no key bounds. Segment states move READY → ACTIVE (`rotate`), ACTIVE → SEALED (`rotate` or `seal`), READY → SEALED only without rows, and SEALED → out of the layout (`flush`). The segments of `rotate` and `seal` must belong to the event's `owner`; an owner has at most one ACTIVE segment. Sealing a SEALED segment again with the same final state changes nothing; a different final state is invalid.

A run is `id`, `level` (0 or 1), `bytes` (the file or object length), `rows`, `lower`, `upper`, `minTs`, `maxTs`. `rows` counts the distinct versions `(key, ts)` the SST stores, tombstones included. `lower` and `upper` are its first and last stored keys, as inclusive hex; they are always present. `minTs` and `maxTs` bound every stored version. Level-1 runs have disjoint key bounds. A checkpoint's first line is `{"generation":g}`; each further line is `{"segment":…}` or `{"run":…}`. A segment line holds `id`, `owner`, `state` (`READY`, `ACTIVE` or `SEALED`), `readyAt`, `activatedAt`, `sealedAt` (milliseconds, 0 until reached), `length` (-1 until sealed), `rows`, `minTs`, `maxTs`, and `lower`, `upper` (`null` until sealed with rows; rules as in a sealed entry). Readers require every field and reject unknown fields.

## Limits

| Item | Limit |
| --- | --- |
| Rows per write | 1–10,000 |
| Record payload | 8 MiB, or the client's lower `max_record_bytes` |
| Key, value | 64 KiB |
| Scans per read | 1–32 |
