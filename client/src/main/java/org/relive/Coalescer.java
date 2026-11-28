package org.relive;

import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.LongAdder;

/**
 * Joins callers onto one run of the work. {@link #get} waits for a run that starts after the call, for callers that must
 * see what happened before they asked; {@link #join} also accepts the run already in progress.
 */
final class Coalescer<T> {
    private final Executor executor;
    private final Callable<T> work;
    private CompletableFuture<T> running, queued;

    Coalescer(Executor executor, Callable<T> work) {
        this.executor = executor;
        this.work = work;
    }

    /** The returned work starts no earlier than this call. */
    CompletableFuture<T> get() {
        synchronized (this) {
            if (running == null) return begin();
            if (queued == null) queued = new CompletableFuture<>();
            return queued;
        }
    }

    /** The run in progress, which may have started before this call, counted in {@code joins}; else a new run. */
    CompletableFuture<T> join(LongAdder joins) {
        synchronized (this) {
            if (running == null) return begin();
            joins.increment();
            return running;
        }
    }

    // Under this monitor.
    private CompletableFuture<T> begin() {
        var future = new CompletableFuture<T>();
        running = future;
        start(future);
        return future;
    }

    private void start(CompletableFuture<T> future) {
        executor.execute(() -> {
            T value = null;
            Throwable failure = null;
            try { value = work.call(); }
            catch (Throwable thrown) { failure = thrown; }
            synchronized (this) {
                running = queued;
                queued = null;
                if (running != null) start(running);
            }
            if (failure == null) future.complete(value);
            else future.completeExceptionally(failure);
        });
    }
}
