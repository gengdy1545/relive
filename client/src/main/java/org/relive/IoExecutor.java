package org.relive;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicInteger;

/** Daemon threads shared by every client in the process. */
final class IoExecutor {
    /** Metadata and file reads. Callers wait, so concurrency follows their own. */
    static final ExecutorService POOL = Executors.newCachedThreadPool(daemons("relive-io-"));

    /**
     * Creation and registration of spare segments. A shared filesystem serializes file opens per mount, so a few
     * threads keep it busy; further preparations queue here, at most one per writer.
     */
    static final ExecutorService PREPARATION = Executors.newFixedThreadPool(4, daemons("relive-prepare-"));

    private IoExecutor() {}

    private static ThreadFactory daemons(String prefix) {
        var number = new AtomicInteger();
        return work -> {
            var thread = new Thread(work, prefix + number.incrementAndGet());
            thread.setDaemon(true);
            return thread;
        };
    }
}
