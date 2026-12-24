package org.relive;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

/**
 * One shard's bounded queue over borrowed clients. Each idle writer takes a whole FIFO prefix
 * of independent requests without waiting for a batch. The caller owns the clients, transaction
 * boundaries and read timestamps. Close this queue before closing any of its clients.
 */
public final class AsyncWriter implements AutoCloseable {
    public static final int CAPACITY = 64;
    public static final int MAX_QUEUE_ROWS = 4096;
    private static final int COMBINE_BYTES = 64 * 1024;
    private static final int MAX_KEY_SKIP_SCAN = 64;
    private final int maxBatchRows, queueRowLimit, combineBytes, maxRecordBytes;
    private final boolean skipBusyKeys;
    private final String shard;
    private final List<Thread> workers = new ArrayList<>();
    private final ArrayDeque<Pending> queue = new ArrayDeque<>();
    private final Set<String> busy = new HashSet<>();
    private int rows, bytes;
    private boolean closing;
    private Throwable failure;

    private record Pending(Protocol.Write write, int bytes, CompletableFuture<Protocol.Ack> result) {
        int size() { return write.rows().size(); }
    }

    private record KeyVersion(String key, long ts) {}

    /**
     * Use distinct writable clients on the same index exclusively for this queue's writes.
     * The limit (1..64) bounds opportunistic combining. A larger caller request runs alone.
     */
    public AsyncWriter(List<ReliveClient> clients, String shard, int maxBatchRows) throws IOException {
        this(clients, shard, maxBatchRows,
                Integer.getInteger("relive.experimental.asyncQueueRows", CAPACITY),
                Integer.getInteger("relive.experimental.asyncCombineBytes", COMBINE_BYTES),
                Boolean.getBoolean("relive.experimental.asyncSkipBusyKeys"));
    }

    /**
     * Explicit queue capacity, combined payload cap and non-conflicting key-skip control.
     * Per-key admission order and force-before-ACK are preserved across all settings.
     */
    public AsyncWriter(List<ReliveClient> clients, String shard, int maxBatchRows,
                       int queueRowLimit, int combineBytes, boolean skipBusyKeys) throws IOException {
        var writers = List.copyOf(clients);
        if (writers.isEmpty() || new HashSet<>(writers).size() != writers.size())
            throw new IllegalArgumentException("Expected distinct writers");
        if (maxBatchRows < 1 || maxBatchRows > CAPACITY)
            throw new IllegalArgumentException("maxBatchRows must be in 1.." + CAPACITY);
        if (queueRowLimit < maxBatchRows || queueRowLimit > MAX_QUEUE_ROWS)
            throw new IllegalArgumentException("queueRowLimit must be in " + maxBatchRows + ".." + MAX_QUEUE_ROWS);
        this.maxBatchRows = maxBatchRows;
        this.queueRowLimit = queueRowLimit;
        this.skipBusyKeys = skipBusyKeys;
        this.shard = shard;
        var first = writers.get(0);
        maxRecordBytes = first.writerLimit(shard, first);
        if (combineBytes < 1024 || combineBytes > maxRecordBytes)
            throw new IllegalArgumentException("combineBytes must be in 1024.." + maxRecordBytes);
        this.combineBytes = combineBytes;
        for (var client : writers) {
            client.writerLimit(shard, first);
            var worker = new Thread(() -> consume(client), "relive-async-" + workers.size());
            worker.setDaemon(true);
            workers.add(worker);
        }
        try {
            workers.forEach(Thread::start);
        } catch (RuntimeException | Error error) {
            synchronized (this) {
                closing = true;
                notifyAll();
            }
            throw error;
        }
    }

    public int maxBatchRows() { return maxBatchRows; }

    public int queueRowLimit() { return queueRowLimit; }

    public int combineBytes() { return combineBytes; }

    public boolean skipBusyKeys() { return skipBusyKeys; }

    /**
     * May block for admission. Requests sharing a key run in admission order. Independent writes
     * may complete out of order. Cancelling a dependent future never withdraws an accepted write.
     * Non-async continuations may run on a writer thread and must not block.
     */
    public CompletionStage<Protocol.Ack> submit(Protocol.Write write) throws IOException {
        int size;
        if (write.rows().size() == 1) {
            var row = write.rows().get(0);
            size = RowCodec.size(new SortedRun.Row(row.key(), row.ts(), row.value()));
        } else {
            size = 0;
            for (var row : ReliveClient.orderedRows(write).values()) size += RowCodec.size(row);
        }
        if (size > maxRecordBytes - Integer.BYTES)
            throw new IllegalArgumentException("Write exceeds the record limit");
        var pending = new Pending(write, size, new CompletableFuture<>());
        synchronized (this) {
            while (true) {
                if (failure != null) throw new IOException("Asynchronous write failed", failure);
                if (closing) throw new IOException("Writer closed");
                if (rows == 0 || (rows + pending.size() <= queueRowLimit
                        && bytes + size <= maxRecordBytes - Integer.BYTES)) break;
                if (workers.contains(Thread.currentThread()))
                    throw new IOException("Cannot wait for admission on a writer thread");
                try {
                    wait();
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new InterruptedIOException("Interrupted before admission");
                }
            }
            queue.addLast(pending);
            rows += pending.size();
            bytes += size;
            notifyAll();
        }
        return pending.result().minimalCompletionStage();
    }

    private static boolean overlaps(Pending request, Set<String> keys) {
        for (var row : request.write().rows()) if (keys.contains(row.key())) return true;
        return false;
    }

    private boolean blocked(Pending request) {
        return overlaps(request, busy);
    }

    /** The same lock protects admission, FIFO selection and ownership of every in-flight key. */
    private synchronized List<Pending> take() throws InterruptedException {
        if (!skipBusyKeys) {
            while (queue.isEmpty() || blocked(queue.getFirst())) {
                if (closing && queue.isEmpty()) return List.of();
                wait();
            }
            var group = new ArrayList<Pending>();
            int count = 0, payload = Integer.BYTES;
            while (!queue.isEmpty()) {
                var next = queue.getFirst();
                if (!group.isEmpty() && (count + next.size() > maxBatchRows
                        || payload + next.bytes() > combineBytes || blocked(next))) break;
                group.add(queue.removeFirst());
                count += next.size();
                payload += next.bytes();
                for (var row : next.write().rows()) busy.add(row.key());
            }
            return group;
        }
        while (true) {
            if (closing && queue.isEmpty()) return List.of();
            var group = selectUnblocked();
            if (!group.isEmpty()) return group;
            wait();
        }
    }

    /**
     * Scans a bounded FIFO prefix so independent writes can run on idle writers while a busy key is
     * in flight, and distinct-timestamp writes to the same non-busy key can coalesce into one
     * atomic forced batch. Every key of every skipped request is added to {@code skipped} so
     * transitive dependencies across multi-key writes are never reordered, and requests sharing the
     * exact same {@code (key, ts)} are never combined into the same batch.
     */
    private List<Pending> selectUnblocked() {
        var group = new ArrayList<Pending>();
        var batchKeys = new HashSet<String>();
        Set<KeyVersion> batchVersions = null;
        Set<String> skipped = null;
        int count = 0, payload = Integer.BYTES, scanned = 0;
        var iterator = queue.iterator();
        while (iterator.hasNext() && scanned < MAX_KEY_SKIP_SCAN) {
            var next = iterator.next();
            scanned++;
            if (blocked(next) || (skipped != null && overlaps(next, skipped))) {
                if (skipped == null) skipped = new HashSet<>();
                for (var row : next.write().rows()) skipped.add(row.key());
                continue;
            }
            if (!group.isEmpty() && overlaps(next, batchKeys)) {
                if (batchVersions == null) {
                    batchVersions = new HashSet<>();
                    for (var member : group) {
                        for (var row : member.write().rows())
                            batchVersions.add(new KeyVersion(row.key(), row.ts()));
                    }
                }
                if (overlapsVersion(next, batchVersions)) {
                    if (skipped == null) skipped = new HashSet<>();
                    for (var row : next.write().rows()) skipped.add(row.key());
                    continue;
                }
            }
            if (!group.isEmpty() && (count + next.size() > maxBatchRows
                    || payload + next.bytes() > combineBytes)) {
                // Preserve FIFO progress once the batch budget is reached instead of starving larger requests.
                break;
            }
            iterator.remove();
            group.add(next);
            count += next.size();
            payload += next.bytes();
            for (var row : next.write().rows()) {
                batchKeys.add(row.key());
                if (batchVersions != null) batchVersions.add(new KeyVersion(row.key(), row.ts()));
            }
            if (count >= maxBatchRows || payload >= combineBytes) break;
        }
        busy.addAll(batchKeys);
        return group;
    }

    private static boolean overlapsVersion(Pending request, Set<KeyVersion> versions) {
        for (var row : request.write().rows()) {
            if (versions.contains(new KeyVersion(row.key(), row.ts()))) return true;
        }
        return false;
    }

    private void consume(ReliveClient client) {
        while (true) {
            List<Pending> group;
            try {
                group = take();
            } catch (InterruptedException stopped) {
                fail(stopped);
                return;
            }
            if (group.isEmpty()) return;
            try {
                var request = group.get(0).write();
                if (group.size() > 1) {
                    var combined = new ArrayList<Protocol.Mutation>();
                    for (var member : group) combined.addAll(member.write().rows());
                    request = new Protocol.Write(combined);
                }
                if (client.write(shard, request).rows() != request.rows().size())
                    throw new IOException("Incomplete Relive acknowledgement");
                for (var member : group) member.result().complete(new Protocol.Ack(member.size()));
            } catch (Throwable error) {
                fail(error);
                for (var member : group) member.result().completeExceptionally(error);
                if (error instanceof Error fatal) throw fatal;
                return;
            } finally {
                synchronized (this) {
                    for (var member : group) {
                        for (var row : member.write().rows()) busy.remove(row.key());
                        rows -= member.size();
                        bytes -= member.bytes();
                    }
                    notifyAll();
                }
            }
        }
    }

    /** Never retry an uncertain append. Other groups already executing retain their own outcomes. */
    private void fail(Throwable error) {
        List<Pending> unsent;
        synchronized (this) {
            if (failure != null) return;
            closing = true;
            failure = error;
            unsent = List.copyOf(queue);
            queue.clear();
            notifyAll();
        }
        for (var item : unsent)
            item.result().completeExceptionally(new IOException("Not submitted after writer failure", error));
    }

    /** Stop admission and wait for every accepted request, even when the closing thread is interrupted. */
    @Override public void close() throws IOException {
        if (workers.contains(Thread.currentThread())) throw new IOException("Cannot close from a writer thread");
        synchronized (this) {
            closing = true;
            notifyAll();
        }
        boolean interrupted = false;
        for (var worker : workers) {
            while (worker.isAlive()) {
                try { worker.join(); }
                catch (InterruptedException retry) { interrupted = true; }
            }
        }
        if (interrupted) Thread.currentThread().interrupt();
        if (failure != null) throw new IOException("Asynchronous write failed", failure);
    }
}
