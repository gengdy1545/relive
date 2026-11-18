# Relive architecture

The [design contract](index-service.md) assigns transactions and timestamps to
the lakehouse caller. The [protocol](local-protocol.md) owns exact request,
visibility, storage and failure semantics. This overview describes the current
CFS/EFS and COS/S3 implementation, not a certified serverless deployment.

```mermaid
flowchart TB
    P[Pixels: transactions, timestamps, encoded keys] --> A[Instance A: KV reads and writes]
    P --> B[Instance B: KV reads and writes]
    A <--> J[CFS/EFS: journal and publication lock]
    B <--> J
    J --> M[Per-instance Memtables]
    M --> F[CFS/EFS: level 0]
    F --> C[Compaction: CFS staging then COS/S3 level 1]
    C --> L[CFS/EFS: checksummed layout and file inventory]
    F --> L
    A --> L
    B --> L
    A --> O[COS/S3: immutable objects read by range]
    B --> O
    C --> O
```

## Version organization

A data row contains only `key`, caller-supplied `ts` and `value`. Null is a
tombstone. The comparator orders key ascending and timestamp descending;
Memtables and files use that same order. File block directories include both
key and timestamp, enabling a seek directly to the eligible history suffix.
Checksummed file timestamp bounds cover every version and tombstone, allowing
impossible exact-version probes to skip data reads. A cursor keeps two decoded
blocks in memory to avoid rereading adjacent boundaries during history seeks.
There is no commit-to-revision translation or metadata namespace of transaction
receipts. Key namespace and logical row identity are encoded by the caller.

## Writes and reads

`IndexServer` sends decoded writes to `IndexStore.writeAsync`. One writer
groups requests by encoded size under the shared
publication lock, catches up, rejects conflicting immutable `(key, ts)` values,
then appends and fsyncs new rows, atomically publishes and syncs their byte
boundary, and installs them before completing ACKs.
The journal is on CFS/EFS; individual writes do not wait for COS/S3 compaction.
Identical row resubmissions are deduplicated without a business commit ID.
Journal arrival order does not determine version order.

`POST /stream` delivers the ordered reads from `IndexStore.stream` as NDJSON.
Reads observe the journal length, sharing an observation only among requests
admitted before it starts. Unreplayed bytes require shared-lock catch-up;
already covered reads take only the in-memory state lock. The
[protocol](local-protocol.md#storage-publication-and-read-selection) specifies
read admission and concurrent appends. Each request copies at most one eligible candidate per logical key from each selected
Memtable range, and captures the relevant
immutable file inventory. Already-open files are pinned there; cold files are
opened after releasing the publication lock. Published inputs remain retained,
so compaction cannot remove a captured file before it is opened. Optional
metadata-cache admission never waits for publication.
Copies are necessary because externally supplied timestamps may arrive below an
already-started read's timestamp; a mutable Memtable alone cannot provide its
captured view. The scan then runs outside the lock. Each file seeks to the read
timestamp and jumps to the next key, preserving tombstones for the final merge.
This avoids walking all retained versions merely to select one.

The candidate copies cost memory and selection time proportional to the chosen
in-memory ranges. The implementation does not claim constant-time snapshots or
unchanged throughput relative to the former internal-revision design.

## Maintenance and recovery

Frozen Memtables cover journal byte intervals. Idle journal catch-up fills at
most one additional frozen Memtable per check, within the existing queue limit.
The background flusher writes outside the lock, then installs only the next checkpoint; redundant publishers
discard their output. Compaction similarly verifies input membership before
replacing files. Background publication refreshes the durable inventory without
forcing a journal replay and nested synchronous flush. Level-1 output is staged only on CFS/EFS, uploaded as an
immutable COS/S3 object and checked before its descriptor can be published.
Readers fetch selected object ranges on bounded memory-cache misses, checking
object identity, range length and the existing file checksums; no disk object
copy is created.

Key bounds include historical and deleted entries. Published L0 files and L1
objects displaced by compaction remain available until all instances stop and
the run is explicitly removed. An open file descriptor or object handle alone
cannot protect an old view across NFS clients and later range requests.
Only outputs proven to have lost publication are deleted online; failures
retain diagnostic state. A losing compactor leaves the published layout and
journal unchanged and reports its wasted work in instance statistics.

The CFS/EFS journal and its published end, layout, storage-namespace identity and optional input
binding, together with immutable files and objects, hold durable state. Caches
and Memtables can be rebuilt by another process.
`Metadata` owns checksums and atomic replacement for the journal end and layout.
`Layout` describes the physical checkpoint and file inventory. Its generation
orders layout publications, while a journal marker alerts readers to a changed
layout even when the checkpoint has stayed at the same byte position.
`ObjectStorage` selects COS/S3 operations from the configured URI scheme and
uses the persisted storage identity to bind each CFS directory to its namespace.

A single shared journal, NFS file locks, background JVM threads and a single
compacted level are prototype choices. Mount validation rejects local storage
and NFS cache/lock settings that do not meet the configured contract. It does
not certify a provider's persistence, lock recovery or fencing under failures.
Startup and a five-second idle check resume durable compaction backlog, including
layouts whose publisher stopped before appending a notification marker. An
interrupted append is discarded only beyond the published journal end. Storage
corruption still fails closed. These mechanisms need available compute and do
not implement a deployment scheduler, automatic scaling, online file GC, log
reclamation or historical GC. See the protocol for failure assumptions and bounds.
