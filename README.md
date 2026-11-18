# Relive

Relive is a serverless index project for real-time lakehouses. Its storage model
is a versioned ordered KV: `(key, ts, value)`. Pixels or another caller owns
transactions, timestamp assignment, index-key encoding and safe read points.
Relive owns version lookup, persistence and storage maintenance.

Instances share an NFSv4 journal, metadata and level-0 files on CFS/EFS. Level-1
files reside in COS/S3 and are read by range without a local disk cache. Writes
acknowledge after the shared journal and its atomically published byte boundary
are forced. Actual cloud durability,
cross-host visibility and serverless deployment still require acceptance on the
selected environment.

## Build and run

Use JDK 17, Maven and Linux. Configure a mounted CFS/EFS directory and a dedicated
COS/S3 prefix using the [storage configuration](docs/local-protocol.md#cloud-storage-configuration).
Production startup rejects local filesystems and unsafe NFS mount options.
From this repository:

```bash
mvn package
java -jar build/relive.jar /path/to/relive.json 7001
java -jar build/relive.jar /path/to/relive.json 7002
```

Both instances must use the same shared directory and object namespace. The
directory's parent must already exist on the mount. Servers bind to loopback;
port 0 chooses a free port and prints a `LISTENING` line. Stop with Ctrl-C.

Write a caller-assigned version, then read it through the other instance:

```bash
curl --fail-with-body http://127.0.0.1:7001/write \
  -H 'Content-Type: application/json' \
  -d '{"rows":[{"key":"100001","ts":20,"value":"aa"}]}'
curl --fail-with-body --no-buffer http://127.0.0.1:7002/stream \
  -H 'Content-Type: application/json' \
  -d '{"ts":25,"scans":[{"lower":"100001","lowerInclusive":true,"upper":"100001","upperInclusive":true,"descending":false,"limit":1}]}'
```

The NDJSON result contains an entry with `{"key":"100001","ts":20,"value":"aa"}`
and ends with `{"done":true,"counts":[1]}`. A write with a
new timestamp updates the logical key; an explicit `"value":null` writes a
versioned tombstone. An empty value is valid. The caller includes table/index
namespaces and any secondary-index PK in the encoded key.

The [protocol](docs/local-protocol.md) specifies requests, encoding,
visibility, persistence, limits and failure behavior. The
[design contract](docs/index-service.md) defines lakehouse responsibility and
serverless requirements; the [architecture](docs/architecture.md) explains storage.

## Tests and bounded POC

```bash
mvn test
python3 -m unittest discover -s src/test/python -p 'test_*.py'
```

The unit suite uses test-only temporary filesystems and a loopback S3 fixture;
these are boundary substitutes, not a production local-storage mode. It checks externally
assigned and out-of-order timestamps, zero/max timestamps, tombstones,
reinsertion, independent range oracles, history skipping, malformed input,
conflicting immutable versions, corruption, maintenance races, pinned readers,
cross-process reads, unpublished-tail recovery, rejected published corruption,
automatic backlog resumption and forced process termination after an ACK.
`mvn -Dtest=IndexStoreTest test` runs the focused storage checks. The Python
suite requires a Linux C compiler and loopback HTTP. It checks the test
injector's write, rename, directory-relative rename and unlink boundaries,
and verifies point-stream completion and the pre-stream error response used
by the recovery probe. Allow 60 seconds.

### Explicit deployment probes

For explicit process interruption checks on real CFS/COS, build the test-only
Linux syscall injector and run the bounded probe:

```bash
cc -std=c11 -shared -fPIC -O2 -Wall -Wextra -Werror \
  src/test/native/journal_fault.c -ldl -o build/journal_fault.so
python3 src/test/python/recovery_probe.py build/relive.jar build/journal_fault.so \
  /path/to/relive.json /mnt/cfs/FRESH_RECOVERY_RUN
```

The injector is excluded from the server artifact. Eight serial cases pause
actual journal appends, boundary/layout renames and uploaded compaction output;
they resume or kill the owning process and check fixed historical values,
tombstones, empty values, replacement writes and automatic maintenance. Each
case derives a fresh CFS directory and COS prefix from the supplied configuration.
Temporary files, effective configurations and logs stay on CFS. Each case has a
180-second watchdog, 30-second startup and 10-second process-exit limits, 256 MiB
heap per process, disabled block cache and a 1 GiB aggregate RSS limit. Planned
storage budgets are 16 MiB CFS and 1 MiB COS per case, with fewer than 1,000 COS
calls; failed states are retained. Stop on the first failed case.
Use `--case CASE_NAME` with a fresh output directory for a single failure diagnostic.
These checks cover one host/NFS client and process loss, not cross-host lease
revocation, power loss, autoscaling, Trace throughput or storage billing. SDK
counters from killed processes are lower bounds; preserve the same-run reports.

For an explicit NFS syscall diagnostic, run
`python3 src/test/python/cfs_latency_probe.py /mnt/cfs/FRESH_OUTPUT`.
It requires an actual NFS mount, checks a 4 KiB payload over 32 rounds, and has
a 60-second internal budget. Bound the outer process separately for hard-NFS
stalls. Its mount counters include all clients on that host using the mount;
they are not automatically attributable to one process.

For a metadata-publication diagnostic, run
`java -Xmx128m -cp build/test-classes:build/relive.jar org.relive.MetadataProbe /mnt/cfs/FRESH_OUTPUT`.
It compares paths with directory-relative operations in four serial cases,
each with four 128-byte file-force/atomic-replace/directory-force cycles and
exact readbacks. Allow 120 seconds internally, a 180-second outer limit,
512 MiB RSS and 2 MiB CFS including reports. Keep JVM temporary files and logs
on CFS. It makes no COS calls and does not certify service recovery or throughput.

For a concurrent journal-observation diagnostic, run
`java -Xmx512m -Drelive.memtable.bytes=67108864 -cp build/test-classes:build/relive.jar org.relive.JournalReadProbe FRESH_CFS_CONFIG.json FRESH_REPORT.json`.
It checks 64 keys at two historical snapshots, first with four readers (64 Gets),
then with 64 readers (1,024 Gets). Allow 120 seconds per phase, a 240-second outer
limit, 1.5 GiB RSS and 4 MiB CFS state. Keep temporary files and logs on CFS.
It makes no object writes and records mount counters around each phase. This
finite engine-API check uses a fitting Memtable; HTTP, L1 and Trace replay need
separate acceptance.

For a sorted-file write and sequential-read diagnostic, run
`java -Xmx128m -cp build/test-classes:build/relive.jar org.relive.SortedWriteProbe FRESH_CFS_CONFIG.json`.
The configured state directory must be absent on a valid CFS mount. It writes
50,000 deterministic rows, verifies every row and records a file SHA-256 plus
mount counters around the write and full verification read. Allow at most 120 seconds, 512 MiB RSS and
8 MiB state; place JVM temporary files and logs on CFS. It makes no COS calls
and does not measure service ACK throughput. Compare fresh directories and
identical content hashes before attributing differences to buffering.

For a fixed-size CFS-to-COS upload diagnostic, run
`java -Xmx128m -cp build/test-classes:build/relive.jar org.relive.UploadProbe FRESH_CFS_CONFIG.json [EXISTING_CFS_INPUT]`.
An optional existing CFS file is read without modification and uploaded under a
fresh object name. Readback compares every byte in 1 MiB chunks; only the fully
verified, unpublished diagnostic object is deleted. Failed attempts retain the
source, first error and SDK counters, including retries.
Use an absent CFS state directory and a dedicated COS prefix. It uploads
3 MiB plus 17 deterministic bytes, verifies every byte using conditional range
reads, and deletes only that verified unpublished object. It retains the CFS
source and records upload time, SDK counters and mount counters. Allow at most
120 seconds, 512 MiB RSS, 8 MiB CFS state and one COS object per run; put JVM
temporary files and logs on CFS. Failed or unknown-result objects are retained.

For a read-only inventory of the configured L1 prefix, run
`java -cp build/test-classes:build/relive.jar org.relive.StorageInventoryProbe CONFIG.json /mnt/cfs/FRESH_REPORT.json`.
It inspects at most 1,000 objects with a 30-second API budget and fails on a
truncated listing. It reports retained bytes and storage classes, including old
and failed outputs; it neither deletes objects nor reconstructs request bills.

For a read-only Bloom-filter diagnostic on an existing CFS state with L0 files,
run `java -Xmx256m -cp build/test-classes:build/relive.jar org.relive.BloomProbe EXISTING_CFS_CONFIG.json /mnt/cfs/FRESH_REPORT.json`.
It selects the largest live L0 file, capped at 64 MiB, checks every historical
key for false negatives, and tests up to 100,000 generated in-range absent keys.
A full second iteration removes real-key collisions before counting positives.
These generated misses are not a Trace workload or a service latency benchmark.
Allow 120 seconds, 512 MiB RSS and up to three file-length reads; there are no
COS calls or index writes. Place temporary files and logs on CFS.

For a stopped state's first L1 metadata access, use
`java -Xmx1g -Drelive.memtable.bytes=268435456 -cp build/test-classes:build/relive.jar org.relive.OpenProbe EXISTING_CFS_CONFIG.json /mnt/cfs/FRESH_REPORT.json`.
All writers must remain stopped. The probe rejects a journal tail whose
conservative memory bound could trigger a flush on open, then compares layout
bytes and journal size/modification time after closing. It also rejects an
unpublished journal suffix or four or more L0 files that could trigger recovery
or automatic maintenance. It records the largest
L1's lower-bound point twice and overlapping Stats waits, including any lock
owner diagnostic. Bound each fresh process to 120 seconds and 1.5 GiB RSS;
store temporary files/logs on CFS. The first-read time includes observer cost,
and only process metadata is cold. This is neither a value oracle nor a
throughput measurement; it sends no mutations or maintenance RPCs.

To compare filter allocation changes on that same input, use
`org.relive.BloomRewriteProbe EXISTING_CFS_CONFIG.json /mnt/cfs/FRESH_OUTPUT_DIRECTORY`
with the same classpath. It writes an unpublished copy, compares every
key/timestamp/value with the source, and repeats the absent-key check. Budget
120 seconds, 512 MiB RSS, 64 MiB output and 385 MiB reads per case. It does not
change the source index or publish to COS.

For a bounded insertion-path comparison, run
`java -Xmx512m -Drelive.memtable.bytes=67108864 -cp build/test-classes:build/relive.jar org.relive.InsertProbe FRESH_CFS_CONFIG.json /mnt/cfs/FRESH_REPORT.json`.
It loads 50,000 even keys into COS L1, inserts 50,000 interleaved odd keys with
four outstanding 1,000-row batches, and checks every ordered key/timestamp/value.
All versions are baseline zero. The engine API diagnostic excludes adapter
overhead and is neither Trace replay nor a sustained-update test. Loading and
its explicit compaction are separate from insertion ACKs and normal drain,
which starts after all requests ACK and checks background activity/eligibility.
Use a fresh CFS directory/COS prefix per case; bound it to 300 seconds, 1 GiB RSS,
256 MiB CFS state, 64 MiB uploaded data and 10,000 SDK calls. Keep JVM temporary
files and logs on CFS, serialize comparisons, and stop on the first failure.

For a finite batch-write and static lookup diagnostic against a fresh cloud
server, run `java -Djdk.httpclient.disableRetryConnect=true -cp build/test-classes:build/relive.jar org.relive.LookupProbe HTTP_URL 256 /mnt/cfs/FRESH_REPORT.json`.
An optional final `READ_CLIENTS` argument accepts 1 (default) or 3; each group
always checks the same three requests. Reports preserve per-call latency,
group elapsed time and host-wide NFS counter snapshots around the query phase.
Use a separate fresh state/prefix for the supported 2,048-key case. Each HTTP request allows 60 seconds. Bound each
driver to 240 seconds and set JVM temporary/error files and logs to CFS; use a
256 MiB server heap, 4 MiB Memtable and 128 MiB driver heap. Stop on the first
failure and retain its state because timed-out writes have unknown outcomes.
The probe checks distinct values over HTTP streams at four snapshots after out-of-order versions,
deletes, reinsertion and maintenance. It records per-query times and SDK counter
snapshots over point, 1%, 10% and full key ranges. Three samples per case are
diagnostic observations, not stable tail percentiles. It is not Trace replay,
a sustainable-load test or a query-speedup comparison.
Its `forced_maintenance_seconds` and `after_forced_maintenance` fields describe
explicit flush/full-compaction requests, not a normal background-idle barrier.

For the bounded two-process publication diagnostic, use Python 3 and the actual
cloud configuration:

```bash
python3 scripts/probe_relive.py build/relive.jar build/test-classes \
  /path/to/relive.json /mnt/cfs/probe-results --maintenance
```

The script runs the Java oracle against two processes, using fresh output and CFS state
directories and a dedicated object prefix. It checks hand-written histories and
complete results at five read timestamps. This explicit probe performs cloud
writes; it is not part of `mvn test`, a saturation benchmark or cross-host
acceptance. Keep its logs and reports on CFS when local storage is prohibited.
Setup allows 10 seconds per server, execution 120 seconds and sampled CFS state
1 GiB, with a 2 GiB free-space preflight (state budget plus reserve). Servers use 256 MiB heaps and the
driver 128 MiB. COS object size, request costs and hard-NFS stalls are not
bounded by those samples; the report is not a total cloud resource measurement.
Use `--keys-per-namespace 32` for the smaller cloud diagnostic (default 512).
With maintenance enabled, both sizes publish the baseline to COS before updates;
the smaller case does not establish the capacity or throughput of the larger one.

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
executable requires `journal.end` and timestamp-bounded SSTs. Use fresh state;
retain a matching frozen binary for historical experiment state.
There is no migration or compatibility reader. SIBench's HTTP-to-gRPC bridge owns
Trace adaptation and request-private overlays; the engine does not read Traces.

Generated output and optional development notes stay out of source delivery.
