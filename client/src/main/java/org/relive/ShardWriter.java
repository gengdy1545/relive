package org.relive;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantLock;

/**
 * One client's writer for one shard: a current ACTIVE segment takes appends while the next one is prepared and
 * registered as READY in the background. Every append holds the lock across its write and force, so an fsync error
 * cannot be reported to another append, and a record follows its predecessor only after that one was durable.
 * A full or failed segment leaves the current position at once; the next append, or a background task when none
 * arrives, publishes one rotation that seals it and activates the spare, and only then appends to the spare.
 *
 * <p>Writes that arrive while a record is being written and forced queue up; the next record holds every queued write
 * that fits one record, each whole, and one force acknowledges them together (group commit). One writer, the leader,
 * appends while the others wait for their own write's outcome. The writes of a record share its outcome: all are
 * acknowledged, all failed before the write began (nothing was written), or all have an unknown outcome; records
 * acknowledged earlier are unaffected. The queue holds at most {@code max_record_bytes} of encoded rows beyond the
 * record being written.
 */
final class ShardWriter {
    private static final long RETRY_NANOS = TimeUnit.SECONDS.toNanos(1);

    /** One write waiting for, or holding, its record's outcome. Guarded by {@link #queue}'s monitor. */
    private static final class Pending {
        final SegmentFormat.Rows rows;
        final long minTs, maxTs, asked, rotationsBefore;
        final String lower, upper;
        boolean done;
        Exception failure;

        Pending(SegmentFormat.Rows rows, long minTs, long maxTs, String lower, String upper, long asked, long rotationsBefore) {
            this.rows = rows;
            this.minTs = minTs;
            this.maxTs = maxTs;
            this.lower = lower;
            this.upper = upper;
            this.asked = asked;
            this.rotationsBefore = rotationsBefore;
        }
    }

    private final Path directory;
    private final LayoutReader layouts;
    private final String owner;
    private final SegmentWriter.Registration registration;
    private final long segmentBytes, segmentRows, prepareTimeoutNanos, readyWaitNanos;
    private final int maxRecordBytes;
    private final int targetRequests;
    /** Guarded by the writer lock, including the entire group wait. */
    private long groupWaitNanos;
    private final Executor preparation, background;
    private final ClientMetrics metrics;
    private final ReentrantLock lock = new ReentrantLock(true);
    /** Writes not yet taken into a record, in arrival order; its monitor also guards their outcomes and the leader role. */
    private final java.util.ArrayDeque<Pending> queue = new java.util.ArrayDeque<>();
    private long queuedBytes;
    private boolean leading;
    private int waitingCallers;
    /** Rotations completed by this writer; a waiter that sees it change waited behind a rotation. */
    private volatile long rotationCount;
    // Guarded by lock.
    private boolean writeFailed;
    private SegmentWriter current;
    private Prepared next;
    private CompletableFuture<Prepared> preparing;
    private long activationWaitEnded;
    private boolean waitedForActivation;
    /** Confirmation is local and monotonic; the Ready event's wall-clock timestamp is diagnostic only. */
    private record Prepared(SegmentWriter file, long eligibleAt) {}
    /** Failed registrations keep their identities until a later publication or layout resolves them. */
    private record Abandoned(LayoutEvent.Ready ready, LayoutEvent.Seal seal) {}
    private final ConcurrentHashMap<UUID, Abandoned> abandoned = new ConcurrentHashMap<>();
    private final AtomicBoolean cleanupScheduled = new AtomicBoolean();
    private final Object cleanup = new Object();
    private boolean preparationFailed;
    private long preparationFailedAt;
    /** The final state of a segment that left the current position and is not yet sealed by a confirmed event. */
    private LayoutEvent.Sealed retiring;
    /** A chosen rotation and its spare keep their identity until the log confirms them. */
    private LayoutEvent.Rotate rotation;
    private SegmentWriter rotationSpare;
    private boolean activated;
    private volatile boolean closed;

    /**
     * With a registration, readers in this process take this writer's durable ends; see {@link LocalSegments}. A record
     * holds at most {@code maxRecordBytes} of payload.
     */
    ShardWriter(Path directory, LayoutReader layouts, String owner, SegmentWriter.Registration registration, long segmentBytes,
                long segmentRows, int maxRecordBytes, long prepareTimeoutMillis, Executor preparation, Executor background,
                ClientMetrics metrics, ReliveClientConfig.GroupCommit groupCommit) {
        this.directory = directory;
        this.layouts = layouts;
        this.owner = owner;
        this.registration = registration;
        this.segmentBytes = segmentBytes;
        this.segmentRows = segmentRows;
        this.maxRecordBytes = Math.min(maxRecordBytes, SegmentFormat.MAX_PAYLOAD_BYTES);
        this.groupWaitNanos = TimeUnit.MICROSECONDS.toNanos(groupCommit.maxWaitMicros());
        this.targetRequests = groupCommit.targetRequests();
        this.prepareTimeoutNanos = TimeUnit.MILLISECONDS.toNanos(prepareTimeoutMillis);
        this.readyWaitNanos = TimeUnit.MILLISECONDS.toNanos(MetaStore.READY_WAIT_MS);
        this.preparation = preparation;
        this.background = background;
        this.metrics = metrics;
    }

    /**
     * Starts preparing the first segment before the first append, so that the confirmation wait elapses while the
     * process readies itself. Failure leaves the writer unchanged: the first append retries the preparation.
     */
    void prime() {
        lock.lock();
        try {
            prepareAhead();
        } finally {
            lock.unlock();
        }
    }

    /**
     * Changes only the deliberate wait, returning the unchanged request target. The caller must stop ingress and
     * drain all responses first. An append failure permanently disqualifies this writer from switching, even
     * after normal segment rotation has restored its ability to append.
     */
    int switchGroupWait(int expectedWaitMicros, int newWaitMicros) throws IOException {
        var expected = new ReliveClientConfig.GroupCommit(expectedWaitMicros, targetRequests);
        var replacement = new ReliveClientConfig.GroupCommit(newWaitMicros, targetRequests);
        if (lock.isHeldByCurrentThread() || !lock.tryLock()) throw new IOException("Writer is busy");
        try {
            synchronized (queue) {
                if (closed) throw new IOException("Writer is closed");
                if (leading || !queue.isEmpty() || waitingCallers != 0) throw new IOException("Pending writes");
                if (writeFailed || retiring != null || rotation != null || preparationFailed || !abandoned.isEmpty()
                        || preparing != null && preparing.isCompletedExceptionally())
                    throw new IOException("Writer failed or has an unresolved segment transition");
                if (groupWaitNanos != TimeUnit.MICROSECONDS.toNanos(expected.maxWaitMicros()))
                    throw new IOException("Unexpected group wait");
                groupWaitNanos = TimeUnit.MICROSECONDS.toNanos(replacement.maxWaitMicros());
                return targetRequests;
            }
        } finally {
            lock.unlock();
        }
    }

    /** A signalled caller may still be waiting to regain the monitor after the queue drains. */
    private void waitForQueue() throws InterruptedException {
        waitingCallers++;
        try { queue.wait(); }
        finally { waitingCallers--; }
    }

    /**
     * Appends and forces the write's rows, possibly in one record with concurrent writes. A failure before the record's
     * write began, such as an unavailable rotation, wrote nothing; a failure after it began leaves the outcome unknown
     * and retires the segment.
     */
    void append(SegmentFormat.Rows rows, long minTs, long maxTs, String lower, String upper) throws IOException {
        var write = new Pending(rows, minTs, maxTs, lower, upper, System.nanoTime(), rotationCount);
        boolean interrupted = false, leader;
        synchronized (queue) {
            // Nothing is queued yet, so an interrupt here leaves nothing written.
            while (queuedBytes > 0 && queuedBytes + rows.bytes().length > maxRecordBytes) {
                try { waitForQueue(); }
                catch (InterruptedException interrupt) {
                    Thread.currentThread().interrupt();
                    throw new IOException("Interrupted while waiting for the writer; nothing was written", interrupt);
                }
            }
            queue.addLast(write);
            queuedBytes += rows.bytes().length;
            queue.notifyAll();
            // A queued write is taken by whichever writer leads; its caller waits for the outcome, not interruptibly.
            while (!write.done && leading) {
                try { waitForQueue(); }
                catch (InterruptedException interrupt) { interrupted = true; }
            }
            leader = !write.done;
            if (leader) leading = true;
        }
        if (leader) lead(write);
        if (interrupted) Thread.currentThread().interrupt();
        if (write.failure instanceof RuntimeException unchecked) throw unchecked;
        if (write.failure != null) throw (IOException) write.failure;
    }

    /** Writes records of queued writes, oldest first, until {@code own} has its outcome; then hands the role on. */
    private void lead(Pending own) {
        boolean interrupted = false;
        lock.lock();
        try {
            while (true) {
                List<Pending> group;
                synchronized (queue) {
                    if (own.done) break;
                    if (groupWaitNanos > 0 && !interrupted) {
                        try { awaitGroup(); }
                        catch (InterruptedException stopWaiting) { interrupted = true; }
                    }
                    group = takeGroup();
                }
                write(group);
            }
        } finally {
            lock.unlock();
            synchronized (queue) {
                leading = false;
                queue.notifyAll();
            }
            // Interrupting a FileChannel write can close the channel. Finish the accepted write first.
            if (interrupted) Thread.currentThread().interrupt();
        }
    }

    /** Under the queue monitor. A previous force or rotation may already have consumed the entire budget. */
    private void awaitGroup() throws InterruptedException {
        long first = queue.getFirst().asked;
        while (queue.size() < targetRequests && queuedBytes + 4 < maxRecordBytes) {
            long remaining = groupWaitNanos - (System.nanoTime() - first);
            if (remaining <= 0) return;
            int rows = 0;
            for (var pending : queue) {
                rows += pending.rows.count();
                if (rows >= SegmentFormat.MAX_ROWS) return;
            }
            TimeUnit.NANOSECONDS.timedWait(queue, remaining);
        }
    }

    /** Under {@link #queue}: the oldest queued writes that fit one record. */
    private List<Pending> takeGroup() {
        var group = new ArrayList<Pending>();
        long rows = 0, bytes = 4;
        for (var write = queue.peekFirst(); write != null; write = queue.peekFirst()) {
            if (!group.isEmpty() && (rows + write.rows.count() > SegmentFormat.MAX_ROWS
                    || bytes + write.rows.bytes().length > maxRecordBytes)) break;
            group.add(queue.pollFirst());
            rows += write.rows.count();
            bytes += write.rows.bytes().length;
            queuedBytes -= write.rows.bytes().length;
        }
        queue.notifyAll();
        return group;
    }

    /** Under the lock: appends and forces one record of the group's writes and gives each its outcome. */
    private void write(List<Pending> group) {
        long started = System.nanoTime();
        for (var write : group) metrics.writerWait.record(started - write.asked);
        boolean rotating = false;
        Exception failure = null;
        try {
            if (closed) throw new IOException("Index client is closed");
            if (current == null) {
                rotating = true;
                rotate();
            }
            var segment = current;
            var parts = new ArrayList<SegmentFormat.Rows>(group.size());
            long rows = 0, minTs = Long.MAX_VALUE, maxTs = Long.MIN_VALUE;
            String lower = null, upper = null;
            for (var write : group) {
                parts.add(write.rows);
                rows += write.rows.count();
                minTs = Math.min(minTs, write.minTs);
                maxTs = Math.max(maxTs, write.maxTs);
                if (lower == null || write.lower.compareTo(lower) < 0) lower = write.lower;
                if (upper == null || write.upper.compareTo(upper) > 0) upper = write.upper;
            }
            byte[] record = SegmentFormat.record(parts);
            try {
                segment.append(record, rows, minTs, maxTs, lower, upper, metrics);
            } catch (IOException | RuntimeException error) {
                leave();
                throw new UnknownOutcome(error);
            }
            metrics.appendedBytes.add(record.length);
            if (segment.rows() >= segmentRows || segment.durable() >= segmentBytes) leave();
            else collectSpare();
        } catch (IOException | RuntimeException error) {
            writeFailed = true;
            failure = error;
        } catch (Error error) {
            writeFailed = true;
            // The record may or may not have been written; its writers learn an unknown outcome, the leader the error.
            finish(group, new UnknownOutcome(error), rotating);
            throw error;
        }
        finish(group, failure, rotating);
    }

    private void finish(List<Pending> group, Exception failure, boolean rotating) {
        long done = System.nanoTime();
        synchronized (queue) {
            for (var write : group) {
                write.failure = copy(failure);
                write.done = true;
                if (waitedForActivation && activationWaitEnded - write.asked >= 0) metrics.activationWaitingWrites.increment();
                // Requests that performed a rotation, that waited behind one, and the others are reported apart.
                (rotating ? metrics.appendRotating : rotationCount != write.rotationsBefore ? metrics.appendBehindRotation
                        : metrics.appendNormal).record(done - write.asked);
            }
            queue.notifyAll();
        }
    }

    /** Each caller gets its own checked exception with the shared cause; an unchecked one is passed on as it is. */
    private static Exception copy(Exception failure) {
        if (failure == null || failure instanceof RuntimeException) return failure;
        if (failure instanceof UnknownOutcome) return new IOException("Write outcome unknown; retry the same rows", failure.getCause());
        return new IOException(failure.getMessage(), failure.getCause() == null ? failure : failure.getCause());
    }

    /** A record's write or force failed after it began. */
    private static final class UnknownOutcome extends IOException {
        UnknownOutcome(Throwable cause) { super(cause); }
    }

    /** The current segment takes no more appends; the request that filled it does not wait for its rotation. */
    private void leave() {
        retiring = current.sealed();
        close(current);
        current = null;
        background.execute(this::rotateIdle);
    }

    /** Rotates for a writer that received no further append; a failure leaves the rotation to the next append. */
    private void rotateIdle() {
        lock.lock();
        try {
            if (!closed && current == null && retiring != null) rotate();
        } catch (IOException | RuntimeException unavailable) {
            // The next append, or close, retries the same rotation.
        } finally {
            lock.unlock();
        }
    }

    /** Seals the retiring segment, if any, and activates a READY spare in one event. */
    private void rotate() throws IOException {
        boolean sealing = retiring != null;
        long started = System.nanoTime();
        try {
            if (rotation == null) {
                var spare = takeSpare(sealing);
                rotation = new LayoutEvent.Rotate(UUID.randomUUID(), owner, sealing ? List.of(retiring) : List.of(),
                        spare.id(), System.currentTimeMillis());
                rotationSpare = spare;
            }
            var event = rotation;
            try {
                layouts.publish(event, null, layout -> admitRotation(layout, event));
            } catch (IOException | RuntimeException unavailable) {
                metrics.rotationFailures.increment();
                throw new IOException("Segment rotation is unavailable; nothing was written", unavailable);
            }
            rotationSpare.activated();
        } finally {
            if (sealing) metrics.rotation.record(System.nanoTime() - started);
        }
        rotationCount++;
        current = rotationSpare;
        rotation = null;
        rotationSpare = null;
        retiring = null;
        activated = true;
        if (sealing) {
            metrics.rotations.increment();
            metrics.sealed.increment();
        }
        prepareAhead();
    }

    /** Preparation and the registration-confirmation wait share one prepare_timeout_ms budget. */
    private SegmentWriter takeSpare(boolean rotating) throws IOException {
        long started = System.nanoTime(), deadline = started + prepareTimeoutNanos;
        collectSpare();
        if (next == null) {
            if (rotating) (preparationFailed ? metrics.spareWaitsAfterFailure : metrics.spareWaitsInFlight).increment();
            if (preparing == null) startPreparation();
            try {
                next = preparing.get(Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
                preparing = null;
                preparationFailed = false;
            } catch (TimeoutException slow) {
                // Preparation continues; a later attempt reuses this same spare and its confirmation time.
                throw new IOException("No segment was prepared within prepare_timeout_ms; nothing was written", slow);
            } catch (ExecutionException failed) {
                preparing = null;
                preparationFailed = true;
                preparationFailedAt = System.nanoTime();
                throw new IOException("Segment preparation failed; nothing was written", failed.getCause());
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IOException("Interrupted while waiting for a prepared segment; nothing was written", interrupted);
            } finally {
                if (rotating) metrics.spareWait.record(System.nanoTime() - started);
            }
        }
        awaitEligible(next, deadline);
        var spare = next.file();
        next = null;
        return spare;
    }

    /** Never activates early, including after a timeout, interruption or spurious wakeup. */
    private void awaitEligible(Prepared spare, long deadline) throws IOException {
        long started = System.nanoTime();
        boolean waited = spare.eligibleAt() - started > 0, completed = false;
        try {
            for (long now = started; spare.eligibleAt() - now > 0; now = System.nanoTime()) {
                long budget = deadline - now;
                if (budget <= 0)
                    throw new IOException("Prepared segment was not eligible within prepare_timeout_ms; nothing was written");
                try { TimeUnit.NANOSECONDS.sleep(Math.min(spare.eligibleAt() - now, budget)); }
                catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IOException("Interrupted while waiting for segment eligibility; nothing was written", interrupted);
                }
            }
            if (System.nanoTime() - deadline > 0)
                throw new IOException("Prepared segment was not eligible within prepare_timeout_ms; nothing was written");
            completed = true;
        } finally {
            long done = System.nanoTime();
            if (waited) {
                activationWaitEnded = done;
                waitedForActivation = true;
            }
            metrics.activationWait.record(waited ? done - started : 0, completed);
            if (!activated) metrics.initialActivationWait.record(waited ? done - started : 0, completed);
        }
    }

    /** Moves a finished preparation into the spare position and restarts a failed one after a pause. */
    private void collectSpare() {
        if (preparing != null && preparing.isDone()) {
            try {
                next = preparing.join();
                preparationFailed = false;
            } catch (CompletionException | CancellationException failed) {
                preparationFailed = true;
                preparationFailedAt = System.nanoTime();
            }
            preparing = null;
        }
        if (!preparationFailed || System.nanoTime() - preparationFailedAt > RETRY_NANOS) prepareAhead();
    }

    /** Keeps one spare in preparation while this writer is open and none is ready; the first one needs no active segment. */
    private void prepareAhead() {
        if (!closed && next == null && preparing == null) startPreparation();
    }

    private void startPreparation() {
        var id = UUID.randomUUID();
        preparing = CompletableFuture.supplyAsync(() -> prepare(id), preparation);
    }

    /** Creates and forces the file with its directory entry, then registers it READY; it holds no records. */
    private Prepared prepare(UUID id) {
        // Do not accumulate READY files while an earlier registration or its empty seal remains uncertain.
        if (!cleanAbandoned()) {
            metrics.preparationFailures.increment();
            throw new CompletionException(new IOException("An abandoned segment could not be sealed; nothing was written"));
        }
        long started = System.nanoTime();
        SegmentWriter file;
        try {
            file = SegmentWriter.create(directory, id, registration);
        } catch (IOException | RuntimeException failure) {
            metrics.preparationFailures.increment();
            throw new CompletionException(failure);
        }
        long created = System.nanoTime();
        metrics.prepareCreate.record(created - started);
        var event = new LayoutEvent.Ready(UUID.randomUUID(), id, owner, System.currentTimeMillis());
        try {
            layouts.publish(event, null, layout -> {
                var segment = layout.segment(id);
                if (segment == null) return true;
                if (segment.ready() && segment.owner().equals(owner)) return false;
                throw new IOException("Prepared segment is registered in another state: " + id);
            });
        } catch (IOException | RuntimeException failure) {
            // Absence of a marker now cannot exclude a request still in flight at the metadata service.
            abandoned.put(id, new Abandoned(event, new LayoutEvent.Seal(UUID.randomUUID(), owner,
                    List.of(LayoutEvent.Sealed.empty(id)), System.currentTimeMillis())));
            metrics.preparationFailures.increment();
            close(file);
            scheduleCleanup();
            throw new CompletionException(failure);
        }
        long registered = System.nanoTime();
        metrics.prepareRegister.record(registered - created);
        metrics.prepare.record(registered - started);
        metrics.prepared.increment();
        var spare = new Prepared(file, registered + readyWaitNanos);
        return spare;
    }

    /**
     * Resolves an unknown registration by retrying the same event identity, then seals it empty. A missing marker is
     * never treated as proof of failure: the old request may still land, but its marker prevents a second landing.
     * No subsequent spare is created until these empty seals are confirmed. Other owners are never touched.
     */
    private boolean cleanAbandoned() {
        if (abandoned.isEmpty()) return true;
        synchronized (cleanup) {
            try {
                for (var unused : List.copyOf(abandoned.values())) {
                    var id = unused.ready().segment();
                    layouts.publish(unused.ready(), null, current -> {
                        var found = current.segment(id);
                        if (found == null) return true;
                        if (!found.owner().equals(owner)) throw new IOException("Abandoned segment changed owner: " + id);
                        if (found.ready() || found.sealed() && found.empty()) return false;
                        throw new IOException("Abandoned segment is not empty: " + id);
                    });
                    layouts.publish(unused.seal(), null, current -> {
                        var found = current.segment(id);
                        if (found == null) return false; // Maintenance may already have removed an empty sealed segment.
                        if (!found.owner().equals(owner)) throw new IOException("Abandoned segment changed owner: " + id);
                        if (found.ready()) return true;
                        if (found.sealed() && found.empty()) return false;
                        throw new IOException("Abandoned segment is not empty: " + id);
                    });
                    metrics.sealed.increment();
                    abandoned.remove(id, unused);
                }
            } catch (IOException | RuntimeException unavailable) {
                metrics.sealFailures.increment();
            }
        }
        boolean complete = abandoned.isEmpty();
        if (!complete) scheduleCleanup();
        return complete;
    }

    /** Unknown registrations are revisited while the client lives, even when no new write arrives. */
    private void scheduleCleanup() {
        if (closed || !cleanupScheduled.compareAndSet(false, true)) return;
        CompletableFuture.delayedExecutor(1, TimeUnit.SECONDS).execute(() -> {
            if (closed) {
                cleanupScheduled.set(false);
                return;
            }
            try {
                background.execute(() -> {
                    cleanupScheduled.set(false);
                    if (!closed) cleanAbandoned();
                });
            } catch (java.util.concurrent.RejectedExecutionException rejected) {
                cleanupScheduled.set(false);
                if (!closed) throw rejected;
            }
        });
    }

    /** True to append the rotation, false when the log already holds it; throws when the layout contradicts it. */
    private boolean admitRotation(Layout layout, LayoutEvent.Rotate event) throws IOException {
        var spare = layout.segment(event.activated());
        if (spare == null || !spare.owner().equals(owner))
            throw new IOException("Spare segment is missing from its layout: " + event.activated());
        int sealed = sealedCount(layout, event.sealed());
        if (spare.ready() && sealed == 0) return true;
        // Only this writer activates its spares, so an active spare means this rotation landed.
        if (spare.active() && sealed == event.sealed().size()) return false;
        throw new IOException("Layout contradicts the rotation to " + event.activated());
    }

    /** How many of the listed segments already hold exactly these final states; throws on any other state. */
    private static int sealedCount(Layout layout, List<LayoutEvent.Sealed> sealed) throws IOException {
        int count = 0;
        for (var seal : sealed) {
            var segment = layout.segment(seal.segment());
            if (segment == null) throw new IOException("Segment is missing from its layout: " + seal.segment());
            if (segment.sealed()) {
                if (!segment.sealedAs(seal)) throw new IOException("Segment was sealed at another length: " + seal.segment());
                count++;
            } else if (segment.ready() && seal.rows() != 0) {
                throw new IOException("Segment was never activated: " + seal.segment());
            }
        }
        return count;
    }

    /**
     * Seals this writer's segments and unused spares in one event; call once, after the last append. Segments whose
     * state cannot be confirmed stay ACTIVE or READY: readable, and reported as stale by maintenance.
     */
    void close(long timeoutMillis) {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
        lock.lock();
        try {
            if (closed) return;
            closed = true;
            if (rotation != null) {
                try {
                    rotate();
                } catch (IOException unavailable) {
                    // Its segments are sealed by this rotation or by nothing; leave them as the log holds them.
                    close(rotationSpare);
                    releaseSpares(0);
                    metrics.sealFailures.increment();
                    return;
                }
            }
            var sealed = new ArrayList<LayoutEvent.Sealed>();
            if (retiring != null) sealed.add(retiring);
            if (current != null) {
                sealed.add(current.sealed());
                close(current);
                current = null;
            }
            for (var spare : releaseSpares(deadline - System.nanoTime())) sealed.add(LayoutEvent.Sealed.empty(spare));
            var listed = new HashSet<UUID>();
            sealed.forEach(seal -> listed.add(seal.segment()));
            // A registration whose outcome was unknown may have landed after its preparation gave up.
            for (var segment : layouts.fresh().segments())
                if (segment.ready() && segment.owner().equals(owner) && listed.add(segment.id()))
                    sealed.add(LayoutEvent.Sealed.empty(segment.id()));
            if (sealed.isEmpty()) return;
            var event = new LayoutEvent.Seal(UUID.randomUUID(), owner, sealed, System.currentTimeMillis());
            layouts.publish(event, null, layout -> {
                int done = sealedCount(layout, event.sealed());
                if (done == 0) return true;
                if (done == event.sealed().size()) return false;
                throw new IOException("Segments were partly sealed by another event");
            });
            metrics.sealed.add(sealed.size());
        } catch (IOException | RuntimeException unavailable) {
            metrics.sealFailures.increment();
        } finally {
            lock.unlock();
        }
    }

    /** Closes the spare and a preparation finishing within the wait; returns the segments they registered. */
    private List<UUID> releaseSpares(long waitNanos) {
        var spares = new ArrayList<UUID>();
        if (next != null) {
            spares.add(next.file().id());
            close(next.file());
            next = null;
        }
        if (preparing != null) {
            var pending = preparing;
            preparing = null;
            try {
                var spare = pending.get(Math.max(0, waitNanos), TimeUnit.NANOSECONDS);
                spares.add(spare.file().id());
                close(spare.file());
            } catch (TimeoutException slow) {
                pending.thenAccept(spare -> close(spare.file()));
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                pending.thenAccept(spare -> close(spare.file()));
            } catch (ExecutionException failed) {
                // Nothing to close; a registration that landed anyway is found in the layout.
            }
        }
        return spares;
    }

    private static void close(SegmentWriter writer) {
        if (writer == null) return;
        try { writer.close(); } catch (IOException ignored) { /* durable bytes are unaffected */ }
    }
}
