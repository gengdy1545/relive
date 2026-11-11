# Relive

Relive is a serverless index project for real-time lakehouses. Its storage model
is a versioned ordered KV: `(key, ts, value)`. Pixels or another caller owns
transactions, timestamp assignment, index-key encoding and safe read points.
Relive owns version lookup, persistence and storage maintenance.

The runnable prototype uses independent JVMs sharing a local filesystem journal
and sorted files. It supports concurrent clients, multiple writers, historical
point/range reads and cross-instance visibility after a durable write ACK.
Remote storage and a serverless deployment remain unimplemented.

## Build and run

Use JDK 17, Maven and Linux with file locks, atomic rename and file/directory
fsync. From this repository:

```bash
mvn package
mkdir -p build/services
java -jar build/relive.jar build/services/demo 7001
```

A second instance can use the same directory on port 7002. The parent directory
must exist. Servers bind to loopback; port 0 chooses a free port and prints a
`LISTENING` line. Stop with Ctrl-C.

Write a caller-assigned version, then read it through the other instance:

```bash
curl --fail-with-body http://127.0.0.1:7001/write \
  -H 'Content-Type: application/json' \
  -d '{"rows":[{"key":"100001","ts":20,"value":"aa"}]}'
curl --fail-with-body http://127.0.0.1:7002/read \
  -H 'Content-Type: application/json' \
  -d '{"ts":25,"scans":[{"lower":"100001","lowerInclusive":true,"upper":"100001","upperInclusive":true,"descending":false,"limit":1}]}'
```

The result contains `{"key":"100001","ts":20,"value":"aa"}`. A write with a
new timestamp updates the logical key; an explicit `"value":null` writes a
versioned tombstone. An empty value is valid. The caller includes table/index
namespaces and any secondary-index PK in the encoded key.

The [local protocol](docs/local-protocol.md) specifies requests, encoding,
visibility, persistence, limits and failure behavior. The
[design contract](docs/index-service.md) defines lakehouse responsibility and
serverless requirements; the [architecture](docs/architecture.md) explains storage.

## Tests and bounded POC

```bash
mvn test
python3 scripts/probe_relive.py build/relive.jar build/test-classes \
  build/probe-results build/services/relive-probe --maintenance
```

The suite uses temporary directories and loopback sockets. It checks externally
assigned and out-of-order timestamps, zero/max timestamps, tombstones,
reinsertion, independent range oracles, history skipping, malformed input,
conflicting immutable versions, corruption, maintenance races, pinned readers,
cross-process reads and forced process termination after an ACK.
`mvn -Dtest=IndexStoreTest test` is a storage-only diagnostic, not a substitute
for the complete suite.

The Python entry point requires Python 3 and runs the Java oracle against two
processes with fresh output/state directories. It uses 512 keys in each of two
encoded namespaces, 512 updates arriving in descending timestamp order and a
hand-checkable write/update/delete/reinsert history. It checks complete results
at five read timestamps after maintenance. Servers use 256 MiB heaps and
256 KiB Memtables; the driver uses 128 MiB. Setup is limited to 10 seconds per
server, execution to 120 seconds and state to 1 GiB, with a 20 GiB free-space
preflight. Same-run reports bind JAR, probe and input digests and record resource
samples. This is a correctness POC, not a saturation or lakehouse benchmark.

## SIBench integration

[SIBench](https://github.com/gengdy1545/SIBench) owns Trace interpretation,
workload scheduling, adapters and independent replay validation. This HTTP
protocol is separate from SIBench's gRPC Index Service; adding the submodule does
not certify an adapter or enroll it in formal comparisons.

When checked out under `index/relive/`, build into the parent repository:

```bash
mvn -f index/relive/pom.xml -Drelive.build.directory="$PWD/build/index/relive" package
```

Preserve historical reports and their matching frozen binaries. The current
executable rejects the former transaction-journal format; use fresh state.
There is no migration or compatibility reader. Existing source Traces remain
inputs for a future matching adapter, not something the engine reads directly.

## Current limits

The prototype uses one shared filesystem journal and file lock. Read selection
copies visible Memtable candidates and pins files under the lock; streaming
runs outside it. This cost grows with the selected in-memory key range. Storage
files use JSON rows, and open-file directories/Bloom filters are cached without
an LRU. Neither cost is bounded by the Memtable charge alone.

There is one compacted level, no version GC, journal reclamation, remote object
backend or certified power-loss recovery. Local fsync is the ACK boundary;
local filesystem tests do not certify EFS, COS/S3, serverless lifecycle behavior
or end-to-end Pixels transactions. Large-scale performance of this KV design
has not been validated.

## Source organization

| Location | Responsibility |
| --- | --- |
| `src/main/java/org/relive/Protocol.java` | KV requests and boundary validation |
| `IndexServer.java`, `IndexClient.java` in the same package | Loopback transport |
| `IndexStore.java` in the same package | Writes, reads, catch-up and maintenance |
| `Layout.java`, `SortedRun.java` in the same package | Checkpoints and sorted storage |
| `src/test/java/org/relive/` | Correctness tests and synthetic POC oracle |
| `scripts/probe_relive.py` | Bounded POC orchestration and sampling |
| `pom.xml` | JDK 17 build and dependencies |

Generated output and optional development notes stay out of source delivery.
