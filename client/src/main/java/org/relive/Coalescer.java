package org.relive;

import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;

/** Shares work that starts after each caller asks; callers arriving during a run wait for the next one. */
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
