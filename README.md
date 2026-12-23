# Relive

Relive is an embedded, versioned ordered key-value index for real-time lakehouses. Clients append to segments on shared NFS storage, coordinate through DynamoDB, and read across segments and SSTs. A separate maintenance job flushes sealed segments and lowers SSTs to object storage.

- Reads select the newest version at or below the caller's timestamp; null values are tombstones.
- Writes are durable when acknowledged and visible to subsequent reads at the appropriate timestamp.
- The caller owns transactions, commit decisions and safe read points.

See [architecture](docs/architecture.md) for semantics and operational limits, and [storage format](docs/format.md) for encoding.

See [random read options](docs/read-optimizations.md) for optional L1 point reuse, batched block reads and four-reader placement.

## Build

Requires JDK 17 and Maven 3.9. Linux x86-64 builds also use GCC and the JDK headers for native I/O.

```bash
mvn -DskipITs install  # unit tests; installs relive-client for embedding
```

## Run

Start a DynamoDB endpoint, such as [DynamoDB Local](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/DynamoDBLocal.html):

```bash
java -Djava.library.path=DynamoDBLocal_lib -jar DynamoDBLocal.jar -sharedDb -dbPath DATA_DIR -port 8000
```

Use a writable, hard NFSv4 mount with ordinary attribute and lookup caching. The client rejects `soft`, `noac`, `lookupcache=none` and `actimeo=0`. The [I/O paths](docs/architecture.md#visibility-assumptions) describe native reads and the Java fallback; `-Drelive.skipNative` builds without native I/O, and `-Drelive.native.disabled=true` disables it at runtime.

Copy [config/client.yaml](config/client.yaml) and set the existing `cfs_root` directory, shards, metadata endpoint and namespace, object bucket, and credential environment-variable names. Export the credentials before running:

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
    var point = new Protocol.Scan("0a01", true, "0a01", true, false, 1);
    client.stream("default", new Protocol.Read(5, List.of(point)), new ReliveClient.ReadSink() {
        public void begin(long ts, int scans) {}
        public void entry(int scan, Protocol.Entry entry) { System.out.println(entry); }
    });
}
```

The first write waits 5.2 seconds after its segment registration is confirmed. Later spares prepare in the background. Closing seals the client's segments. `ReliveClient.openReader` skips writer preparation and rejects writes. `ReliveClient.processStats()` reports shared cache, tail-read and metadata metrics.

## Maintenance

`relive-compactor.jar` runs one round, prints one JSON report per shard and exits; a shard failure produces exit status 1. Options include `--shard ID`, `--temporary DIR`, `--no-flush`, `--no-lower`, `--no-checkpoint` and `--plan-collection`. Limits come from the configuration's `maintenance` section.

Use a scheduler to invoke the job, or the bundled Python runner for periodic launches with process and resource limits:

```bash
scripts/run_maintenance.py --jar compactor/build/relive-compactor.jar --config client.yaml \
  --interval 30 --timeout 900 --memory-mb 2048 --log maintenance.jsonl
```

Use [Lambda workers](docs/lambda.md) to run flushes and range merges outside the scheduler.
A normal round and `--plan-collection` do not delete data. Only an explicit single-shard
`--collect` round reclaims eligible files. Review [the protection rules](docs/lambda.md#reclamation)
before running it.

## Test

```bash
mvn test                                         # unit tests
python3 -m unittest discover -s src/test/python  # scheduler tests
RELIVE_DYNAMODB_ENDPOINT=http://127.0.0.1:8000 AWS_ACCESS_KEY_ID=local AWS_SECRET_ACCESS_KEY=local \
RELIVE_IT_CFS_ROOT=/mnt/cfs/relive-it mvn -pl client verify   # integration tests
```

Integration tests exercise metadata publication, cross-client visibility, rotation and maintenance. Without `RELIVE_IT_CFS_ROOT`, they use a local temporary directory and do not validate NFS behavior. Optional variables:

- `RELIVE_IT_PEER_ROOT`: the same directory through a second, independently cached mount (for example `nosharecache`). Readers on it must see every acknowledged write, also across rotations.
- `RELIVE_IT_COS_BUCKET`: lowers to a real COS bucket. The test removes the objects it uploads.
