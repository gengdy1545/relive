package org.relive;

import java.io.IOException;
import java.nio.file.Path;

/** Immutable objects named by unique keys: level-1 SSTs. */
interface ObjectStore extends AutoCloseable {
    /** Uploads a complete file and confirms its stored length. */
    void put(String key, Path file) throws IOException;

    /** Opens an object of known length for range reads. */
    SortedRun.Input open(String key, long bytes) throws IOException;

    @Override void close();
}
