package org.relive;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/** Only the caller waits for other queries. Helpers do synchronous reads of blocks this query owns. */
final class PointIO {
    private PointIO() {}

    @FunctionalInterface interface Read { void run() throws IOException; }

    // Never queue a query for capacity. Extra work across all clients is limited to three helpers.
    private static final Semaphore HELPERS = new Semaphore(3);

    static void check(long deadline) throws IOException {
        if (Thread.currentThread().isInterrupted()) throw new IOException("Interrupted during point read");
        if (deadline - System.nanoTime() <= 0) throw new IOException("Read exceeded query_max_ms");
    }

    static ReadCache.Sized await(CompletableFuture<ReadCache.Sized> other, long deadline) throws IOException {
        check(deadline);
        try {
            return other.get(deadline - System.nanoTime(), TimeUnit.NANOSECONDS);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted waiting for a shared block", interrupted);
        } catch (TimeoutException expired) {
            throw new IOException("Read exceeded query_max_ms waiting for a shared block", expired);
        } catch (java.util.concurrent.ExecutionException error) {
            throw Futures.unwrap(error);
        }
    }

    static void run(List<Read> reads, long deadline) throws IOException {
        check(deadline);
        if (reads.size() <= 1) {
            if (!reads.isEmpty()) reads.get(0).run();
            check(deadline);
            return;
        }
        var owner = Thread.currentThread();
        var next = new AtomicInteger();
        var failure = new AtomicReference<Throwable>();
        Runnable work = () -> {
            try {
                while (failure.get() == null && !owner.isInterrupted()) {
                    int i = next.getAndIncrement();
                    if (i >= reads.size()) break;
                    check(deadline);
                    reads.get(i).run();
                }
            } catch (Throwable error) {
                failure.compareAndSet(null, error);
            }
        };
        var helpers = new CompletableFuture<?>[Math.min(3, reads.size() - 1)];
        try {
            for (int i = 0; i < helpers.length; i++) {
                if (!HELPERS.tryAcquire()) break;
                try {
                    helpers[i] = CompletableFuture.runAsync(work, IoExecutor.POOL);
                } catch (RejectedExecutionException rejected) {
                    break;
                } finally {
                    if (helpers[i] == null) HELPERS.release();
                }
            }
            work.run();
        } finally {
            // join is uninterruptible. Never cancel a read or release its pin while it is in storage.
            for (var helper : helpers) if (helper != null) {
                helper.join();
                HELPERS.release();
            }
        }
        if (failure.get() != null) throw Futures.unwrap(failure.get());
        check(deadline);
    }
}
