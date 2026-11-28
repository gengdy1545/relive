package org.relive;

import java.io.IOException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;

/** Waits for asynchronous work and surfaces its I/O failure unchanged. */
final class Futures {
    private Futures() {}

    static <T> T join(CompletableFuture<T> future) throws IOException {
        try {
            return future.get();
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted while waiting for index I/O", interrupted);
        } catch (ExecutionException failure) {
            throw unwrap(failure);
        }
    }

    static IOException unwrap(Throwable failure) {
        while (failure instanceof CompletionException || failure instanceof ExecutionException) failure = failure.getCause();
        if (failure instanceof IOException io) return io;
        if (failure instanceof RuntimeException runtime) throw runtime;
        if (failure instanceof Error error) throw error;
        return new IOException(failure);
    }
}
