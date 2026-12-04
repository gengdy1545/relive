package org.relive;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.MappedByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.ReadableByteChannel;
import java.nio.channels.WritableByteChannel;
import java.util.Map;

/** Per-segment force injection; all other operations use the real file channel. */
final class ForceChannel extends FileChannel {
    @FunctionalInterface interface Action { void run() throws IOException; }

    private final FileChannel delegate;
    private final Action action;

    private ForceChannel(FileChannel delegate, Action action) {
        this.delegate = delegate;
        this.action = action;
    }

    /** Install between writes, before submitting concurrent requests. */
    @SuppressWarnings("unchecked")
    static void beforeForce(ReliveClient client, String shard, Action action) {
        var writers = (Map<MetaStore.Shard, ShardWriter>) field(client, "writers");
        var writer = writers.entrySet().stream().filter(entry -> entry.getKey().id().equals(shard))
                .findFirst().orElseThrow().getValue();
        beforeForce((SegmentWriter) field(writer, "current"), action);
    }

    static void beforeForce(SegmentWriter writer, Action action) {
        if (writer == null) throw new AssertionError("No active segment to instrument");
        try {
            var channel = SegmentWriter.class.getDeclaredField("channel");
            channel.setAccessible(true);
            var delegate = (FileChannel) channel.get(writer);
            if (delegate instanceof ForceChannel previous) delegate = previous.delegate;
            channel.set(writer, new ForceChannel(delegate, action));
        } catch (ReflectiveOperationException failure) {
            throw new AssertionError(failure);
        }
    }

    private static Object field(Object instance, String name) {
        try {
            var field = instance.getClass().getDeclaredField(name);
            field.setAccessible(true);
            return field.get(instance);
        } catch (ReflectiveOperationException failure) {
            throw new AssertionError(failure);
        }
    }

    @Override public void force(boolean metadata) throws IOException { action.run(); delegate.force(metadata); }
    @Override public int read(ByteBuffer dst) throws IOException { return delegate.read(dst); }
    @Override public int read(ByteBuffer dst, long position) throws IOException { return delegate.read(dst, position); }
    @Override public long read(ByteBuffer[] dsts, int offset, int length) throws IOException { return delegate.read(dsts, offset, length); }
    @Override public int write(ByteBuffer src) throws IOException { return delegate.write(src); }
    @Override public int write(ByteBuffer src, long position) throws IOException { return delegate.write(src, position); }
    @Override public long write(ByteBuffer[] srcs, int offset, int length) throws IOException { return delegate.write(srcs, offset, length); }
    @Override public long position() throws IOException { return delegate.position(); }
    @Override public FileChannel position(long position) throws IOException { delegate.position(position); return this; }
    @Override public long size() throws IOException { return delegate.size(); }
    @Override public FileChannel truncate(long size) throws IOException { delegate.truncate(size); return this; }
    @Override public long transferTo(long position, long count, WritableByteChannel target) throws IOException {
        return delegate.transferTo(position, count, target);
    }
    @Override public long transferFrom(ReadableByteChannel src, long position, long count) throws IOException {
        return delegate.transferFrom(src, position, count);
    }
    @Override public MappedByteBuffer map(MapMode mode, long position, long size) throws IOException {
        return delegate.map(mode, position, size);
    }
    @Override public FileLock lock(long position, long size, boolean shared) throws IOException { return delegate.lock(position, size, shared); }
    @Override public FileLock tryLock(long position, long size, boolean shared) throws IOException { return delegate.tryLock(position, size, shared); }
    @Override protected void implCloseChannel() throws IOException { delegate.close(); }
}
