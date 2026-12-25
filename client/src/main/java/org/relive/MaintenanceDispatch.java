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
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorCompletionService;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import java.nio.file.Files;

/** Synchronous scatter/gather. Workers never receive database credentials or publish layouts. */
public record MaintenanceDispatch(Transport transport, long rangeBytes, int concurrency, int attempts,
                                  long invocationTimeoutMillis) {
    /** AWS Lambda max execution is 15 minutes; bound each RPC so dropped responses leave room to retry. */
    public static final long DEFAULT_INVOCATION_TIMEOUT_MS = 930_000L;

    /** Package-private hook for unit tests to exercise local parallel range splitting on small fixtures. */
    static volatile long localMinRangeBytesOverride = 0L;

    static int localLowerConcurrency(ReliveClientConfig.Maintenance limits) {
        if (limits.flushConcurrency() <= 1) return 1;
        return Math.min(8, Math.max(limits.flushConcurrency(), Runtime.getRuntime().availableProcessors()));
    }

    static long localMinRangeBytes(ReliveClientConfig.Maintenance limits) {
        long override = localMinRangeBytesOverride;
        return override > 0 ? override : Math.max(3L * limits.sstBytes(), 192L << 20);
    }

    private static int localDiskSlots(ReliveClientConfig.Maintenance limits, int concurrency) {
        return Math.max(MaintenanceWorker.pipelinedDiskSlots(limits),
                Math.min(2 * concurrency, (int) Math.min(16L, (768L << 20) / Math.max(1L, limits.sstBytes()))));
    }

    static int expectedLocalWorkers(MaintenanceDispatch remote, ReliveClientConfig config, ObjectStore objects,
                                    Maintenance.Selection selection) {
        if (remote != null || selection == null || objects == null || !objects.supportsAsyncPut()) return 1;
        var limits = config.maintenance();
        int concurrency = localLowerConcurrency(limits);
        if (concurrency <= 1) return 1;
        int cap = Math.min(concurrency, localDiskSlots(limits, concurrency));
        long minRange = localMinRangeBytes(limits);
        long totalReplaced = selection.level1().stream().mapToLong(Layout.Run::bytes).sum();
        long target = Math.max(minRange, totalReplaced / Math.max(1L, 2L * concurrency));
        int jobs = 0;
        for (var band : selection.bands()) {
            long bandBytes = band.level1().stream().mapToLong(Layout.Run::bytes).sum();
            int splits = bandBytes >= 2 * minRange ? cutsForBand(band, selection.level0(), target).size() + 1 : 1;
            jobs += splits;
        }
        return Math.max(1, Math.min(jobs, cap));
    }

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
        return cutsForAnchors(anchors, target, null, null);
    }

    private static List<String> cutsForBand(Maintenance.Band band, List<Layout.Run> level0, long target) {
        var anchors = band.level1().isEmpty() ? level0 : band.level1();
        return cutsForAnchors(anchors, target, band.from(), band.to());
    }

    private static List<String> cutsForAnchors(List<Layout.Run> anchors, long target, String bandFrom, String bandTo) {
        var ordered = anchors.stream().sorted(Comparator.comparing(Layout.Run::lower)).toList();
        var cuts = new ArrayList<String>();
        long remaining = target;
        String previous = null;
        for (var run : ordered) {
            String key = run.lower();
            boolean inside = (bandFrom == null || key.compareTo(bandFrom) > 0)
                    && (bandTo == null || key.compareTo(bandTo) < 0);
            if (previous != null && !previous.equals(key) && run.bytes() > remaining && inside) {
                cuts.add(key);
                remaining = target;
            }
            remaining -= run.bytes();
            previous = key;
        }
        return cuts;
    }

    static Result execute(MaintenanceDispatch remote, ReliveClientConfig config, UUID storage, Path temporary,
                          ObjectStore objects, MetaStore.Lease lease, UUID job, List<Layout.Segment> segments,
                          Maintenance.Selection selection, long deadline, Guard guard) throws IOException {
        var store = config.objectStore();
        String bucket = store == null ? "" : store.bucket();
        String prefix = store == null ? "" : store.prefix();
        if (selection == null) {
            var work = new Work(1, job, storage, lease.shard().id(), lease.token(), bucket, prefix,
                    config.maintenance(), segments, List.of(), null, null);
            if (remote == null)
                return new MaintenanceWorker(work, config.cfsRoot(), temporary, objects, deadline, false).execute();
            return remote.gather(List.of(work), deadline, guard);
        }
        int version = Boolean.getBoolean("relive.experimental.directoryHints") ? 2 : 1;
        if (remote != null) {
            var all = new ArrayList<Layout.Run>(selection.level0());
            // Workers open merge inputs normally. Keep input bytes independent of hint adoption.
            selection.level1().stream().map(Layout.Run::withoutTail).forEach(all::add);
            var cuts = cuts(selection, remote.rangeBytes());
            var jobs = new ArrayList<Work>(cuts.size() + 1);
            for (int i = 0; i <= cuts.size(); i++) {
                String from = i == 0 ? null : cuts.get(i - 1);
                String to = i == cuts.size() ? null : cuts.get(i);
                var runs = all.stream().filter(r -> (from == null || r.upper().compareTo(from) >= 0)
                        && (to == null || r.lower().compareTo(to) < 0)).toList();
                jobs.add(new Work(version, job, storage, lease.shard().id(), lease.token(), bucket, prefix,
                        config.maintenance(), List.of(), runs, from, to));
            }
            return remote.gather(jobs, deadline, guard);
        }
        // Local execution: respect untouched-L1 bands and split large bands across local parallel workers.
        var limits = config.maintenance();
        int concurrency = objects != null && objects.supportsAsyncPut() ? localLowerConcurrency(limits) : 1;
        long minRange = localMinRangeBytes(limits);
        long totalReplaced = selection.level1().stream().mapToLong(Layout.Run::bytes).sum();
        long splitTarget = Math.max(minRange, totalReplaced / Math.max(1L, 2L * concurrency));
        var jobs = new ArrayList<Work>();
        for (var band : selection.bands()) {
            var bandAll = new ArrayList<Layout.Run>(selection.level0());
            band.level1().stream().map(Layout.Run::withoutTail).forEach(bandAll::add);
            long bandL1Bytes = band.level1().stream().mapToLong(Layout.Run::bytes).sum();
            var bandCuts = concurrency > 1 && bandL1Bytes >= 2 * minRange
                    ? cutsForBand(band, selection.level0(), splitTarget) : List.<String>of();
            for (int i = 0; i <= bandCuts.size(); i++) {
                String from = i == 0 ? band.from() : bandCuts.get(i - 1);
                String to = i == bandCuts.size() ? band.to() : bandCuts.get(i);
                var runs = bandAll.stream().filter(r -> (from == null || r.upper().compareTo(from) >= 0)
                        && (to == null || r.lower().compareTo(to) < 0)).toList();
                jobs.add(new Work(version, job, storage, lease.shard().id(), lease.token(), bucket, prefix,
                        limits, List.of(), runs, from, to));
            }
        }
        if (jobs.size() == 1 && selection.skippedFiles() == 0) {
            return new MaintenanceWorker(jobs.get(0), config.cfsRoot(), temporary, objects, deadline, false).execute();
        }
        return runLocal(jobs, selection, config, temporary, objects, deadline, guard, concurrency);
    }

    private static Result runLocal(List<Work> jobs, Maintenance.Selection selection, ReliveClientConfig config,
                                   Path temporary, ObjectStore objects, long deadline, Guard guard,
                                   int requestedConcurrency) throws IOException {
        long began = System.nanoTime();
        var limits = config.maintenance();
        boolean trackConservation = selection.skippedFiles() > 0;
        @SuppressWarnings("unchecked")
        Map<UUID, Long>[] jobL0Counts = trackConservation ? new Map[jobs.size()] : null;
        Result[] results = new Result[jobs.size()];

        int totalDiskSlots = localDiskSlots(limits, requestedConcurrency);
        int workerThreads = objects != null && objects.supportsAsyncPut()
                ? Math.max(1, Math.min(jobs.size(), Math.min(requestedConcurrency, totalDiskSlots))) : 1;

        if (workerThreads <= 1) {
            for (int i = 0; i < jobs.size(); i++) {
                guard.check();
                Map<UUID, Long> counts = trackConservation ? new java.util.HashMap<>() : null;
                if (trackConservation) jobL0Counts[i] = counts;
                results[i] = new MaintenanceWorker(jobs.get(i), config.cfsRoot(), temporary, objects,
                        deadline, false, null, counts).execute();
            }
        } else {
            int uploaderThreads = Math.max(2, Math.min(totalDiskSlots, workerThreads));
            ExecutorService sharedUploader = Executors.newFixedThreadPool(uploaderThreads, runnable -> {
                var thread = new Thread(runnable, "relive-lower-upload");
                thread.setDaemon(true);
                return thread;
            });
            Set<Path> sharedTempFiles = ConcurrentHashMap.newKeySet();
            var shared = new MaintenanceWorker.SharedUpload(sharedUploader, new Semaphore(totalDiskSlots), sharedTempFiles);
            ExecutorService pool = Executors.newFixedThreadPool(workerThreads, runnable -> {
                var thread = new Thread(runnable, "relive-lower-worker");
                thread.setDaemon(true);
                return thread;
            });
            var completion = new ExecutorCompletionService<Integer>(pool);
            var futures = new ArrayList<Future<Integer>>(jobs.size());
            boolean ok = false;
            try {
                for (int i = 0; i < jobs.size(); i++) {
                    int idx = i;
                    Map<UUID, Long> counts = trackConservation ? new ConcurrentHashMap<>() : null;
                    if (trackConservation) jobL0Counts[idx] = counts;
                    futures.add(completion.submit(() -> {
                        guard.check();
                        results[idx] = new MaintenanceWorker(jobs.get(idx), config.cfsRoot(), temporary, objects,
                                deadline, false, shared, counts).execute();
                        return idx;
                    }));
                }
                for (int done = 0; done < jobs.size(); done++) {
                    long remaining = deadline - System.nanoTime();
                    if (remaining <= 0) throw new IOException("Maintenance worker deadline reached");
                    Future<Integer> finished;
                    try {
                        finished = completion.poll(remaining, TimeUnit.NANOSECONDS);
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        throw new IOException("Interrupted while lowering ranges", interrupted);
                    }
                    if (finished == null) throw new IOException("Maintenance worker deadline reached");
                    try {
                        finished.get();
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        throw new IOException("Interrupted while lowering ranges", interrupted);
                    } catch (ExecutionException failed) {
                        throw Futures.unwrap(failed);
                    }
                }
                ok = true;
            } finally {
                if (!ok) {
                    for (var f : futures) f.cancel(true);
                }
                pool.shutdownNow();
                sharedUploader.shutdownNow();
                boolean interrupted = Thread.interrupted();
                try {
                    try { pool.awaitTermination(5, TimeUnit.SECONDS); }
                    catch (InterruptedException ignored) { interrupted = true; }
                    try { sharedUploader.awaitTermination(5, TimeUnit.SECONDS); }
                    catch (InterruptedException ignored) { interrupted = true; }
                } finally {
                    if (interrupted) Thread.currentThread().interrupt();
                }
                for (var leftover : List.copyOf(sharedTempFiles)) {
                    try { Files.deleteIfExists(leftover); }
                    catch (IOException ignored) { /* best-effort temp cleanup */ }
                }
            }
        }

        // Verify per-L0 row-count conservation across disjoint bands whenever untouched L1 files were skipped.
        if (trackConservation) {
            var totalsByL0 = new java.util.HashMap<UUID, Long>();
            for (var counts : jobL0Counts) {
                if (counts != null) counts.forEach((id, c) -> totalsByL0.merge(id, c, Long::sum));
            }
            for (var l0 : selection.level0()) {
                long observed = totalsByL0.getOrDefault(l0.id(), 0L);
                if (observed != l0.rows()) {
                    throw new IOException("L0 row count mismatch across skipped-L1 bands for " + l0.id()
                            + ": observed " + observed + " != expected " + l0.rows());
                }
            }
        }

        var ids = new HashSet<UUID>();
        var outputs = new ArrayList<Layout.Run>();
        var totals = new LinkedHashMap<String, Long>();
        for (int i = 0; i < jobs.size(); i++) {
            var job = jobs.get(i);
            var result = results[i];
            if (result == null || !job.digest().equals(result.digest()))
                throw new IOException("Mismatched worker response");
            if (result.outputs().isEmpty()) throw new IOException("Missing or unexpected output");
            for (var run : result.outputs()) {
                if (!ids.add(run.id()) || job.version() == 1 && run.tailBytes() != 0 || run.level() != 1
                        || job.lower() != null && run.lower().compareTo(job.lower()) < 0
                        || job.upper() != null && run.upper().compareTo(job.upper()) >= 0
                        || !outputs.isEmpty() && outputs.get(outputs.size() - 1).upper().compareTo(run.lower()) >= 0)
                    throw new IOException("Invalid or overlapping worker output");
                outputs.add(run);
            }
            result.phases().forEach((k, v) -> totals.merge(k, v, Long::sum));
        }
        totals.put("worker_wall", TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - began));
        totals.put("worker_tasks", (long) jobs.size());
        totals.put("local_concurrency", (long) workerThreads);
        return new Result(jobs.get(0).job().toString(), outputs, totals);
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
