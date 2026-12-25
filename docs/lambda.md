# Maintenance workers on AWS Lambda

Build the Java 17 reactor with `mvn package`. Deploy the **same** shaded
`compactor/build/relive-compactor.jar` to Lambda and to the scheduler. The client does
not invoke the function. A separate JVM owns the shard lease, calls the published
Lambda version synchronously and commits results. Give the scheduler the client
storage settings, DynamoDB permissions for maintenance, and permission to invoke the
worker version in the object storage region. The Lambda SDK uses the default AWS
credential provider chain.

```bash
java -jar relive-compactor.jar client.yaml --shard default \
  --lambda relive-worker:1 --range-bytes 1073741824 --parallelism 4 --attempts 3
```

Omit `--lambda` to run the same file transformations in the scheduler process.
Remote failures never switch execution to the local engine. Each round checks the
existing flush and lower thresholds and runs eligible jobs until the deadline or an
empty queue. Run the scheduler again after a failure. It reads the committed layout
and plans remaining work. A failed round can have committed earlier tasks.

## Deployment contract

Use Java 17 with the stream handler `org.relive.compactor.MaintenanceHandler`.
Mount an EFS access point at `/mnt/relive` whose root is exactly the coordinator's
`cfs_root`. Use an identity able to create and read SSTs in the storage UUID directory.
The execution role needs EFS mount and write, VPC ENI management, CloudWatch logging
and object Get/Put for one prefix. Provide `RELIVE_BUCKET` and `RELIVE_PREFIX` matching
the client, with no trailing slash. The function uses its execution role and regional
AWS S3 endpoint. Configure S3 connectivity for the VPC. No DynamoDB or S3 deletion
permission is required by the worker. Restrict invocation to trusted schedulers.
A worker receives private key boundaries in the body. Do not log payloads.

Plan for the memory of all overlapping inputs of one worker, including L0 directories,
read-ahead buffers and the decoded flush input. Provide space in /tmp for up to three
output SSTs (pipelined lower bounds simultaneous temporary files to at most 224 MiB of
configured `sst_bytes`, falling back to one SST at `sst_bytes >= 128 MiB`) plus the largest
single key history. Size each task for a comfortable margin before
the Lambda timeout. Keep the scheduler alive through the entire round. A worker
deadline does not interrupt an in-progress storage syscall.

## Partitioning and publication

* One flush transforms one frozen batch of sealed segments. A lower uses the existing
  FIFO L0 selection and its exact L1 overlaps. The range target groups whole L1 files
  by their sorted first keys. With no L1 it uses L0 first keys. The target is a hint,
  not a hard total input limit. A very large file or a group with identical lower keys
  may remain one job. L0 files spanning boundaries contribute to several workers.
* Contiguous ranges extend from negative to positive infinity. Each cut is included on
  the right only. Inputs are filtered by file bounds, then scanned with bounded seeks.
  Each version of one key, including tombstones, goes to the same worker. Conflicting
  duplicate versions fail the task.
* Retries use the original request. Workers create new UUIDs on each attempt. Multiple
  physical executions can finish. The scheduler accepts one result per planned range,
  in key order, checks the request SHA-256, output level, IDs and disjoint bounds, and
  validates the replacement against a fresh layout. It rejects oversize events before
  the DynamoDB transaction. Reduce the batch or adjust SST sizing if that happens.
* The publisher reuses one event ID across transaction retries. A single existing
  DynamoDB transaction checks the head and lease owner/token and installs the event
  and marker. Readers can observe either the complete old or complete new layout.
  Unrelated concurrent writer events survive revalidation. The round has a single
  publisher per shard. Parallelism is within one lower. A coordinator crash can
  require replaying all uncommitted ranges.
* In remote task reports, `worker_wall` is elapsed milliseconds for dispatch and
  gathering, `worker_tasks` counts planned invocations and `worker_calls` includes
  attempts. Other worker phase times are sums across winning attempts and overlap.
  Invocation costs and worker memory are outside the scheduler's resource group.

## Reclamation

```bash
java -jar relive-compactor.jar client.yaml --shard default \
  --no-flush --no-lower --no-checkpoint --plan-collection
java -jar relive-compactor.jar client.yaml --shard default --collect
```

The first command is an audit. Only the second command authorizes physical deletion,
for exactly one shard. Use the same storage identity and reader protection settings
as every client. Grant the collector S3 DeleteObject on the matching prefix. On a
versioned bucket a delete can leave a noncurrent version. No ordinary maintenance or
audit invocation deletes replaced data.

Every remote output UUID has an EFS ticket under `.maintenance-SHARD` before the
worker starts writing. Publication releases winning tickets. A lost response,
cancelled worker or failed transaction can leave a ticket behind. A collector under
a newer lease waits at least one hour plus clock skew and at least the retirement
grace. It verifies continuous event history and live references. A previously
published output is never deleted through the pending-ticket path. Untracked files
remain untouched. The regular collection plan lists EFS files and retirement
candidates, not all pending S3 uploads.

For committed replacements the collector backfills missing retirements, checks
the original replacement event, elapsed grace and current references, then deletes
retired files idempotently. A completed retirement gets a journal marker. A failure
can leave a partial set of deletions, so rerun the collector. A trimmed event history
blocks collection. Preserve the journal, immutable IDs, and historical events until
a compatible compaction policy for this bookkeeping is available.
