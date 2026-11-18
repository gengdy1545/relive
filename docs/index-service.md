# Index service design contract

Relive provides a serverless ordered KV index for real-time lakehouses. The
implemented subset is specified by the [protocol](local-protocol.md).
SIBench owns the gRPC binding and its acceptance checks. Relive owns the HTTP
contract, durable storage and engine acceptance.

## Responsibility and input boundary

A stored data version has exactly three fields:

| Field | Meaning |
| --- | --- |
| `key` | Caller-encoded logical entry, including namespace and PK where needed |
| `ts` | Caller-assigned, nonnegative signed int64 version timestamp |
| `value` | Opaque complete value; null is a logical tombstone |

The caller owns transactions, Commit/Abort, isolation, transaction-local reads,
timestamp assignment, primary/secondary index maintenance and query-group
union/intersection. There is no Relive business commit ID, parent chain,
transaction staging, internal data revision or independent per-row identity.
A storage checkpoint position or layout generation is physical progress, not a
source version or a safe lakehouse snapshot.

Relive orders each logical key's versions by descending timestamp. Historical
reads select the largest timestamp not greater than the explicit read point;
a selected tombstone hides older values. Timestamps may arrive out of order
and contain gaps. An unseen read timestamp is valid and does not establish
that all its source changes have arrived.

Pixels or another integration must ensure that queried versions are committed
and that every index update needed by a read point has completed. If
uncommitted/aborted entries reach the shared index, timestamp comparison alone
cannot exclude them. That integration must supply a correct visibility path;
Relive does not infer transaction status or source completeness. A single KV
write batch is not a transaction spanning several calls, tables or data files.

## Compute lifecycle and durable state

The target is replaceable compute with no unique authoritative state in a
compute instance and no requirement for users to manage fixed index servers or
perform routine maintenance. Within an explicitly verified storage and failure
model, pausing, terminating or replacing compute during an operation must preserve
acknowledged writes, visibility rules and published storage structures. Service
and maintenance must resume automatically once compute and storage are available;
resource allocation must follow foreground demand and maintenance backlog.
Acknowledged storage writes must survive losing the accepting instance; another
participant must recover from shared durable information.
Memory, open handles and caches may accelerate reads but must be rebuildable.
The implementation keeps journal/metadata/L0 state on CFS/EFS and L1 objects
on COS/S3, with no production local-disk fallback or disk object cache.
Actual storage publication primitives, durability and fencing must be verified
on the selected deployment. Shared filesystems and object APIs are not
interchangeable merely because both store bytes.

Multiple independent participants may write. Coordination must prevent lost
writes and unsafe maintenance publication, including when instances pause or
are replaced. This does not require Relive to coordinate lakehouse transactions.
The current implementation uses shared NFSv4 file locks; deployment failure
and fencing behavior still require verification. A serverless maintenance
scheduler has not been selected.

## Write acknowledgment and reads

After a successful durable write ACK, a new read through another participant
must include that version when its timestamp is eligible, unless a later
eligible version supersedes it. A query retains its captured storage view.
Read timestamps are chosen by the caller; there is no automatic current source
snapshot, source watermark or completeness claim based on the largest timestamp.

Storage catch-up, persistence and cross-instance visibility are separate costs.
The implementation forces the CFS/EFS journal and atomically publishes its durable
byte boundary before acknowledgment, and catches
readers up before selecting their view. COS/S3 persistence follows compaction,
not each write ACK. The actual provider's durability and visibility boundaries,
and production lakehouse integration, still require acceptance.

## Maintenance and retained history

Flush and compaction must preserve every retained version and tombstone, publish
complete file inventories and protect active readers. Key bounds and Bloom
filters may prune only when they cannot exclude a valid result. Maintenance
requires bounded execution and backlog behavior suitable for the compute
lifecycle. Instances rediscover durable backlog on startup and periodically
while idle; an invocation's background threads alone do not provide compute
availability or automatic scaling. Those deployment responsibilities remain
unimplemented pending platform selection.

Version GC, journal reclamation and physical file deletion need explicit
retention/protection rules. RowID/Locator resolution and lakehouse file rewrites
remain the caller's concern; correct KV results alone do not prove correct
historical data retrieval.

## Validation boundary

Small tests use filesystem and object-service substitutes to validate KV logic, including
out-of-order versions, historical point/range results, deletion/reinsertion,
multiple writers, post-ACK visibility, maintenance and process replacement.
The configured cloud POC is a separate workflow. Unit tests do not certify real
Pixels transaction visibility, CFS/EFS/COS/S3 semantics,
serverless deployment, complete Trace replay or capacity/performance at scale.
The [build and test instructions](../README.md#tests-and-bounded-poc) include
the local checks and separately bounded deployment probes.

Production acceptance needs explicit inputs, resource budgets, duration and stop
conditions. Measure durable write latency, source-to-query availability, lookup
latency, maintenance costs and cold-instance recovery separately, with build and
input identities from the same run. Millisecond latency remains a research
target rather than a guarantee.
