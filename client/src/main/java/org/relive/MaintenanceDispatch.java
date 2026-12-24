package org.relive;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;

/** Synchronous scatter/gather. Workers never receive database credentials or publish layouts. */
public record MaintenanceDispatch(Transport transport, long rangeBytes, int concurrency, int attempts,
                                  long invocationTimeoutMillis) {
    /** AWS Lambda max execution is 15 minutes; bound each RPC so dropped responses leave room to retry. */
    public static final long DEFAULT_INVOCATION_TIMEOUT_MS = 930_000L;

    @FunctionalInterface
    public interface Transport {
        String invoke(String request, long remainingMillis) throws IOException;
    }

    @FunctionalInterface
    interface Guard { void check() throws IOException; }

    public MaintenanceDispatch(Transport transport, long rangeBytes, int concurrency, int attempts) {
        this(transport, rangeBytes, concurrency, attempts, DEFAULT_INVOCATION_TIMEOUT_MS);
    }

    public MaintenanceDispatch {
        Objects.requireNonNull(transport);
        if (rangeBytes < 1 || concurrency < 1 || concurrency > 64 || attempts < 1 || attempts > 5
                || invocationTimeoutMillis < 1_000L || invocationTimeoutMillis > 1_800_000L)
            throw new IllegalArgumentException("Invalid range size, concurrency, retry limit or invocation timeout");
    }

    // Explicit protocol. Bounds are inclusive on the left and exclusive on the right.
    record Work(int version, UUID job, UUID storage, String shard, long token, String bucket, String prefix,
                ReliveClientConfig.Maintenance limits, List<Layout.Segment> segments, List<Layout.Run> runs,
                String lower, String upper) {
        Work {
            MetaStore.identifier(shard);
            segments = List.copyOf(segments);
            runs = List.copyOf(runs);
            if (version != 1 && (version != 2 || !segments.isEmpty()) || job == null || storage == null || token < 1 || limits == null
                    || segments.isEmpty() == runs.isEmpty()
                    || !segments.isEmpty() && (lower != null || upper != null || segments.stream().anyMatch(s -> !s.sealed()))
                    || lower != null && upper != null && lower.compareTo(upper) >= 0)
                throw new IllegalArgumentException("Invalid maintenance job");
        }

        boolean flush() { return !segments.isEmpty(); }

        String digest() {
            try {
                return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                        .digest(Protocol.JSON.toJson(this).getBytes(StandardCharsets.UTF_8)));
            } catch (NoSuchAlgorithmException impossible) { throw new AssertionError(impossible); }
        }

        Result result(List<Layout.Run> outputs, Map<String, Long> phases) {
            return new Result(digest(), outputs, phases);
        }
    }

    record Result(String digest, List<Layout.Run> outputs, Map<String, Long> phases) {
        Result {
            outputs = List.copyOf(outputs);
            phases = Map.copyOf(phases);
        }
    }

    /** Lambda entry boundary. Mount, bucket, prefix and credentials come from the deployment alone. */
    public static String worker(String request, Path root, Path temporary, ReliveClientConfig.ObjectStorage storage,
                                long remainingMillis) throws IOException {
        var work = Protocol.decode(request, Work.class);
        if (!storage.bucket().equals(work.bucket()) || !storage.prefix().equals(work.prefix()))
            throw new IOException("Worker storage binding differs");
        try (var objects = work.flush() ? null : S3ObjectStore.connect(storage)) {
            return runWorker(work, root, temporary, objects, remainingMillis);
        }
    }

    static String runWorker(Work job, Path root, Path temporary, ObjectStore objects, long remainingMillis)
            throws IOException {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(remainingMillis);
        var result = new MaintenanceWorker(job, root, temporary, objects, deadline, true).execute();
        String reply = Protocol.JSON.toJson(result);
        // A single result this large cannot fit a publication with all hints anyway.
        if (job.version() == 2 && reply.getBytes(StandardCharsets.UTF_8).length > 390 * 1024)
            return Protocol.JSON.toJson(job.result(result.outputs().stream().map(Layout.Run::withoutTail).toList(),
                    result.phases()));
        return reply;
    }

    // Start a new range at an actual file's first key. L1 is disjoint, L0 may span several tasks.
    // Include inter-file gaps in exactly one range. Never split an individual key's versions.
    static List<String> cuts(Maintenance.Selection selection, long target) {
        var anchors = selection.level1().isEmpty() ? selection.level0() : selection.level1();
        var ordered = anchors.stream().sorted(Comparator.comparing(Layout.Run::lower)).toList();
        var cuts = new ArrayList<String>();
        long remaining = target;
        String previous = null;
        for (var run : ordered) {
            if (previous != null && !previous.equals(run.lower()) && run.bytes() > remaining) {
                cuts.add(run.lower());
                remaining = target;
            }
            remaining -= run.bytes();
            previous = run.lower();
        }
        return cuts;
    }

    static Result execute(MaintenanceDispatch remote, ReliveClientConfig config, UUID storage, Path temporary,
                          ObjectStore objects, MetaStore.Lease lease, UUID job, List<Layout.Segment> segments,
                          Maintenance.Selection selection, long deadline, Guard guard) throws IOException {
        var all = new ArrayList<Layout.Run>();
        if (selection != null) {
            all.addAll(selection.level0());
            // Workers open merge inputs normally. Keep input bytes independent of hint adoption.
            selection.level1().stream().map(Layout.Run::withoutTail).forEach(all::add);
        }
        var cuts = selection == null || remote == null ? List.<String>of() : cuts(selection, remote.rangeBytes());
        int version = selection != null && Boolean.getBoolean("relive.experimental.directoryHints") ? 2 : 1;
        var jobs = new ArrayList<Work>();
        var store = config.objectStore();
        for (int i = 0; i <= cuts.size(); i++) {
            String from = i == 0 ? null : cuts.get(i - 1);
            String to = i == cuts.size() ? null : cuts.get(i);
            var runs = all.stream().filter(r -> (from == null || r.upper().compareTo(from) >= 0)
                    && (to == null || r.lower().compareTo(to) < 0)).toList();
            jobs.add(new Work(version, job, storage, lease.shard().id(), lease.token(),
                    store == null ? "" : store.bucket(), store == null ? "" : store.prefix(),
                    config.maintenance(), segments, runs, from, to));
        }
        if (remote == null)
            return new MaintenanceWorker(jobs.get(0), config.cfsRoot(), temporary, objects, deadline, false).execute();
        return remote.gather(jobs, deadline, guard);
    }

    private Result gather(List<Work> jobs, long deadline, Guard guard) throws IOException {
        long began = System.nanoTime();
        var calls = new AtomicLong();
        var pool = Executors.newFixedThreadPool(Math.min(jobs.size(), concurrency));
        try {
            var pending = jobs.stream().map(job -> pool.submit(() -> invoke(job, deadline, guard, calls))).toList();
            var ids = new HashSet<UUID>();
            var outputs = new ArrayList<Layout.Run>();
            var totals = new LinkedHashMap<String, Long>();
            for (int i = 0; i < pending.size(); i++) {
                var result = pending.get(i).get(deadline - System.nanoTime(), TimeUnit.NANOSECONDS);
                var job = jobs.get(i);
                if (!job.digest().equals(result.digest())) throw new IOException("Mismatched worker response");
                boolean empty = job.flush() && job.segments().stream().allMatch(Layout.Segment::empty);
                if (result.outputs().isEmpty() != empty) throw new IOException("Missing or unexpected output");
                for (var run : result.outputs()) {
                    if (!ids.add(run.id()) || job.version() == 1 && run.tailBytes() != 0 || run.level() != (job.flush() ? 0 : 1)
                            || job.lower() != null && run.lower().compareTo(job.lower()) < 0
                            || job.upper() != null && run.upper().compareTo(job.upper()) >= 0
                            || !outputs.isEmpty() && outputs.get(outputs.size()-1).upper().compareTo(run.lower()) >= 0)
                        throw new IOException("Invalid or overlapping worker output");
                    outputs.add(run);
                }
                result.phases().forEach((k, v) -> totals.merge(k, v, Long::sum));
            }
            totals.put("worker_wall", TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - began));
            totals.put("worker_tasks", (long) jobs.size());
            totals.put("worker_calls", calls.get());
            return new Result(jobs.get(0).job().toString(), outputs, totals);
        } catch (TimeoutException expired) {
            throw new IOException("Maintenance worker deadline reached", expired);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted while gathering worker outputs", interrupted);
        } catch (ExecutionException failed) {
            throw Futures.unwrap(failed);
        } finally {
            // A cancelled RPC can still leave files. A later fenced collector handles those attempts.
            pool.shutdownNow();
        }
    }

    private Result invoke(Work job, long deadline, Guard guard, AtomicLong calls) throws IOException {
        String request = Protocol.JSON.toJson(job);
        for (int attempt = 1; ; attempt++) {
            guard.check();
            long remaining = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime());
            if (remaining <= 0 || Thread.currentThread().isInterrupted()) throw new IOException("Worker cancelled");
            long attemptBudget = Math.min(remaining, invocationTimeoutMillis);
            calls.incrementAndGet();
            try {
                String response = transport.invoke(request, attemptBudget);
                return Protocol.decode(response, Result.class);
            } catch (IOException transientFailure) {
                if (attempt >= attempts) throw transientFailure;
                try { Thread.sleep(ThreadLocalRandom.current().nextLong(50L << attempt, 150L << attempt)); }
                catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IOException("Worker retry interrupted", interrupted);
                }
            }
        }
    }
}
