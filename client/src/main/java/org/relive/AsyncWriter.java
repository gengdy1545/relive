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
    private static final int COMBINE_BYTES = 64 * 1024;
    private final int maxBatchRows, maxRecordBytes;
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

    /**
     * Use distinct writable clients on the same index exclusively for this queue's writes.
     * The limit (1..64) bounds opportunistic combining. A larger caller request runs alone.
     */
    public AsyncWriter(List<ReliveClient> clients, String shard, int maxBatchRows) throws IOException {
        var writers = List.copyOf(clients);
        if (writers.isEmpty() || new HashSet<>(writers).size() != writers.size())
            throw new IllegalArgumentException("Expected distinct writers");
        if (maxBatchRows < 1 || maxBatchRows > CAPACITY)
            throw new IllegalArgumentException("maxBatchRows must be in 1.." + CAPACITY);
        this.maxBatchRows = maxBatchRows;
        this.shard = shard;
        var first = writers.get(0);
        maxRecordBytes = first.writerLimit(shard, first);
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
                if (rows == 0 || (rows + pending.size() <= CAPACITY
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

    private boolean blocked(Pending request) {
        for (var row : request.write().rows()) if (busy.contains(row.key())) return true;
        return false;
    }

    /** The same lock protects admission, FIFO selection and ownership of every in-flight key. */
    private synchronized List<Pending> take() throws InterruptedException {
        while (queue.isEmpty() || blocked(queue.getFirst())) {
            if (closing && queue.isEmpty()) return List.of();
            wait();
        }
        var group = new ArrayList<Pending>();
        int count = 0, payload = Integer.BYTES;
        while (!queue.isEmpty()) {
            var next = queue.getFirst();
            if (!group.isEmpty() && (count + next.size() > maxBatchRows
                    || payload + next.bytes() > COMBINE_BYTES || blocked(next))) break;
            group.add(queue.removeFirst());
            count += next.size();
            payload += next.bytes();
            for (var row : next.write().rows()) busy.add(row.key());
        }
        return group;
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
