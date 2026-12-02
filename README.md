# Relive

Relive is a serverless, versioned, ordered key-value index for real-time lakehouses fed by ordered CDC. There is no Relive server: an embedded client in each caller process appends to its own segments on a shared NFS filesystem (CFS/EFS) and registers them in a DynamoDB metadata table. Any number of clients read and write the same index concurrently. A separate maintenance job, run on short-lived compute, turns sealed segments into SSTs and lowers them to object storage.

- **Versioned.** Every entry is `(key, ts, value)`. A read at `ts` returns, per key, the newest version at or below `ts`; a null value is a tombstone.
- **Durable on acknowledgement.** A write returns after the record holding it, which concurrent writes of the same client may share, is forced to its segment. Every fresh read issued afterwards, by any client, sees it. A read may instead name the writes it depends on (`after`), or accept a recent prefix (`observed`: one bound per active segment, fixed from what the host already knows, never extended during the read), to skip metadata requests.
- **Caller-owned transactions.** Timestamps, commit decisions and safe read points come from the caller.

See [architecture](docs/architecture.md) and the [storage format](docs/format.md).

## Modules

| Module | Artifact | Role |
| --- | --- | --- |
| `client` | `relive-client.jar`, `relive-client-cli.jar` | Embedded read/write library, the maintenance round, and a one-operation CLI |
| `compactor` | `relive-compactor.jar` | Self-contained maintenance job, one round per start |
| `scripts` | `run_maintenance.py` | Local scheduler that starts the job like short-lived compute |

## Build

JDK 17 and Maven 3.9:

```bash
mvn -DskipITs install  # unit tests; installs relive-client for embedding
```

## Run

Start a DynamoDB endpoint. For development, use [DynamoDB Local](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/DynamoDBLocal.html):

```bash
java -Djava.library.path=DynamoDBLocal_lib -jar DynamoDBLocal.jar -sharedDb -dbPath DATA_DIR -port 8000
```

Mount CFS/EFS as a writable, hard NFSv4 mount with ordinary attribute and lookup caching. The client rejects `soft`, `noac`, `lookupcache=none` and `actimeo=0`. Segments written by the reading process are read through the page cache up to their writer's durable end; others are read with exact `O_DIRECT` reads through a bundled native library (Linux x86-64, glibc 2.28 or later; `-Drelive.native.disabled=true` turns it off). Without it, reads use Java `O_DIRECT` aligned to the mount's block size; mount with `bsize=4096` to keep those small. Then adapt [config/client.yaml](config/client.yaml): `cfs_root` is an existing empty directory on that mount, `shards` are the index's shard IDs, `metastore` names the endpoint, table, namespace and credential variables, and `object_store` names the bucket for level-1 SSTs.

```bash
CLI=client/build/relive-client-cli.jar
java -jar $CLI client.yaml init
echo '{"rows":[{"key":"0a01","ts":5,"value":"ff"}]}' | java -jar $CLI client.yaml write default
echo '{"ts":5,"scans":[{"lower":null,"lowerInclusive":false,"upper":null,"upperInclusive":false,"descending":false,"limit":0}]}' \
  | java -jar $CLI client.yaml read default
java -jar compactor/build/relive-compactor.jar client.yaml        # one maintenance round
```

Keys and values are lowercase hex. A failed write has an unknown outcome; repeating it with the same values is safe.

Embedded use:

```java
var config = ReliveClientConfig.load(Path.of("client.yaml"));
ReliveClient.initialize(config);
try (var client = ReliveClient.open(config)) {
    client.write("default", new Protocol.Write(List.of(new Protocol.Mutation("0a01", 5, "ff"))));
    var ack = client.write("default", new Protocol.Write(List.of(new Protocol.Mutation("0a01", 6, "fe"))));
    client.stream("default", new Protocol.Read(5, List.of(scan)), sink);                    // fresh
    client.stream("default", new Protocol.Read(6, List.of(scan)), sink,
            Protocol.Consistency.after(ack.dependency()));                                   // sees that write
}
```

Closing a client seals its segments. `ReliveClient.processStats()` reports the process-wide read cache, tail reads, layout cache and metadata requests by operation.

## Maintenance

Each start of `relive-compactor.jar` runs one round and exits. The round takes each shard's lease, flushes sealed segments to level-0 SSTs, lowers level-0 SSTs to object storage, records the files each publication replaced, writes layout checkpoints, and prints one JSON report per shard; it exits with status 1 if a shard failed. Options: `--shard ID` (repeatable), `--temporary DIR`, `--no-flush`, `--no-lower`, `--no-checkpoint`, `--plan-collection` (report which replaced files a collector could delete and why). Limits come from the `maintenance` section of the configuration.

Start it from any scheduler: a cron job, a managed timer that launches a function or one-off container, or an event source that passes the affected `--shard`. Repeated, overlapping or missed starts are safe; later rounds do any remaining work. Locally, `scripts/run_maintenance.py` imitates short-lived compute: it starts a fresh JVM per round with a heap limit, a private temporary directory, a wall-clock limit enforced with `SIGKILL`, optional overlap and random kills, and logs each round as one JSON line:

```bash
scripts/run_maintenance.py --jar compactor/build/relive-compactor.jar --config client.yaml \
  --interval 30 --timeout 900 --memory-mb 2048 --log maintenance.jsonl
```

Maintenance never deletes files or objects; a collection plan only reports. See [architecture](docs/architecture.md#maintenance).

## Test

```bash
mvn test                                         # unit tests
python3 -m unittest discover -s src/test/python  # scheduler tests
RELIVE_DYNAMODB_ENDPOINT=http://127.0.0.1:8000 AWS_ACCESS_KEY_ID=local AWS_SECRET_ACCESS_KEY=local \
RELIVE_IT_CFS_ROOT=/mnt/cfs/relive-it mvn -pl client verify   # integration tests
```

Unit tests cover the segment format and torn tails, local durable ends and their failure cases, scripted cached sizes, page caches and servers for uncached and observed tail reads, the shared layout cache (catch-up, checkpoint recovery after missing events, stale refreshes, failures, coalescing), read dependencies, retirement records and collection plans, the segment lifecycle and its layout events, file statistics and the pruning of files before they are opened, client writes and reads, group commit (shared records, whole writes within record limits, failed forces and unavailable rotations reaching exactly the writes of their record), rotations with unknown or unavailable publications, failed or slow spare preparation, failed appends, and maintenance under contention, unknown outcomes, lost leases, failed uploads, corrupt inputs and concurrent layout changes, including parallel against serial flushes, reads across output boundaries and lowering batches bounded by their level-0 bytes. The integration tests run the metadata protocol, clients, rotations and maintenance against DynamoDB and the mounted filesystem. Without `RELIVE_IT_CFS_ROOT` they use a local temporary directory. Optional variables:

- `RELIVE_IT_PEER_ROOT`: the same directory through a second, independently cached mount (for example `nosharecache`). Readers on it must see every acknowledged write, also across rotations.
- `RELIVE_IT_COS_BUCKET`: lowers to a real COS bucket. The test removes the objects it uploads.
