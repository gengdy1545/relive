package org.relive;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/** Object storage in memory; {@code failPuts} rejects the next uploads after reading their file. */
class MemoryObjectStore implements ObjectStore {
    final Map<String, byte[]> objects = new ConcurrentHashMap<>();
    final AtomicInteger failPuts = new AtomicInteger();

    @Override public void put(String key, Path file) throws IOException {
        byte[] bytes = Files.readAllBytes(file);
        if (failPuts.getAndUpdate(n -> Math.max(0, n - 1)) > 0) throw new IOException("injected upload failure");
        if (objects.putIfAbsent(key, bytes) != null) throw new IOException("object overwritten: " + key);
    }

    @Override public SortedRun.Input open(String key, long bytes) throws IOException {
        byte[] data = objects.get(key);
        if (data == null || data.length != bytes) throw new IOException("Missing object " + key);
        return new SortedRun.Input() {
            @Override public long size() { return data.length; }
            @Override public ByteBuffer read(int length, long offset) {
                return ByteBuffer.wrap(java.util.Arrays.copyOfRange(data, (int) offset, (int) offset + length));
            }
            @Override public void close() {}
        };
    }

    @Override public void delete(String key) { objects.remove(key); }

    @Override public void close() {}
}
