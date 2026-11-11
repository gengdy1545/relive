# Relive architecture

The [design contract](index-service.md) assigns transactions and timestamps to
the lakehouse caller. The [local protocol](local-protocol.md) owns exact request,
visibility, storage and failure semantics. This overview describes the current
local-filesystem implementation, not a certified serverless deployment.

```mermaid
flowchart TB
    P[Pixels: transactions, timestamps, encoded keys] --> A[Instance A: KV reads and writes]
    P --> B[Instance B: KV reads and writes]
    A <--> J[Shared journal and publication lock]
    B <--> J
    J --> M[Per-instance Memtables]
    M --> F[Background flush: level 0]
    F --> C[Compaction: level 1]
    C --> L[Checksummed layout and file inventory]
    F --> L
    A --> L
    B --> L
```

## Version organization

A data row contains only `key`, caller-supplied `ts` and `value`. Null is a
tombstone. The comparator orders key ascending and timestamp descending;
Memtables and files use that same order. File block directories include both
key and timestamp, enabling a seek directly to the eligible history suffix.
There is no commit-to-revision translation or metadata namespace of transaction
receipts. Key namespace and logical row identity are encoded by the caller.

## Writes and reads

`writeAsync` queues bounded requests. One writer groups them under the shared
publication lock, catches up, rejects conflicting immutable `(key, ts)` values,
then appends and fsyncs new rows before installing them and completing ACKs.
Identical row resubmissions are deduplicated without a business commit ID.
Journal arrival order does not determine version order.

A read catches up under the same lock, copies at most one eligible candidate
per logical key from each selected Memtable range, and pins relevant files.
Copies are necessary because externally supplied timestamps may arrive below an
already-started read's timestamp; a mutable Memtable alone cannot provide its
captured view. The scan then runs outside the lock. Each file seeks to the read
timestamp and jumps to the next key, preserving tombstones for the final merge.
This avoids walking all retained versions merely to select one.

The candidate copies cost memory and selection time proportional to the chosen
in-memory ranges. The implementation does not claim constant-time snapshots or
unchanged throughput relative to the former internal-revision design.

## Maintenance and recovery

Frozen Memtables cover journal byte intervals. The background flusher writes
outside the lock, then installs only the next checkpoint; redundant publishers
discard their output. Compaction similarly verifies input membership before
replacing files. Key bounds include historical and deleted entries, and pinned
local file descriptors protect active reads while old files are unlinked.

The journal, checksummed layout, immutable files and optional input binding
hold durable state. Caches and Memtables can be rebuilt by another process.
Layout generations and journal offsets coordinate storage publication only;
neither is a lakehouse timestamp or source-completeness certificate.

A single shared journal, local file locks, background JVM threads and a single
compacted level are prototype choices. Remote storage publication, fencing,
serverless maintenance execution, log reclamation and historical GC require
separate designs and deployment validation. See the protocol for current bounds.
