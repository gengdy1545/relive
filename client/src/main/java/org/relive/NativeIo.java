package org.relive;

import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;

/**
 * Exact uncached reads through a small JNI library bundled in the jar ({@code src/main/native/reliveio.c}). Java's
 * {@code ExtendedOpenOption.DIRECT} aligns position, length and buffer to the block size the file system reports, which
 * an NFS mount reports as its wsize (1 MiB on CFS), so every Java direct read starts at a 1 MiB boundary. The Linux NFS
 * client accepts unaligned direct reads, so these calls read exactly the requested bytes. When the library cannot be
 * loaded, {@link #available()} is false and readers keep the aligned Java path.
 */
final class NativeIo {
    private static final String RESOURCE = "/native/linux-x86_64/libreliveio.so";
    private static final Throwable UNAVAILABLE = load();

    private NativeIo() {}

    private static Throwable load() {
        if (Boolean.getBoolean("relive.native.disabled")) return new UnsupportedOperationException("disabled");
        if (!"Linux".equals(System.getProperty("os.name")) || !"amd64".equals(System.getProperty("os.arch")))
            return new UnsupportedOperationException("no native library for this platform");
        try (InputStream library = NativeIo.class.getResourceAsStream(RESOURCE)) {
            if (library == null) return new UnsupportedOperationException("native library missing from the jar");
            Path file = Files.createTempFile("reliveio-", ".so");
            try {
                Files.copy(library, file, StandardCopyOption.REPLACE_EXISTING);
                System.load(file.toString());
            } finally {
                // A loaded library stays mapped after its file is removed.
                Files.deleteIfExists(file);
            }
            return null;
        } catch (IOException | RuntimeException | LinkageError failure) {
            return failure;
        }
    }

    static boolean available() { return UNAVAILABLE == null; }

    /** Why the library is unavailable, for reports; null when it is loaded. */
    static String unavailableReason() { return UNAVAILABLE == null ? null : String.valueOf(UNAVAILABLE); }

    /** A read-only descriptor opened with O_DIRECT. */
    static int openDirect(Path path) throws IOException { return opened(openDirect0(path.toString()), path, "open(O_DIRECT)"); }

    /** A buffered read-only descriptor: its reads and size come from this host's caches. */
    static int openBuffered(Path path) throws IOException { return opened(openBuffered0(path.toString()), path, "open"); }

    private static int opened(int fd, Path path, String call) throws IOException {
        if (fd == -2) throw new java.nio.file.NoSuchFileException(path.toString());
        if (fd < 0) throw new IOException(call + " failed with errno " + -fd + ": " + path);
        return fd;
    }

    /** The file size this host caches; on NFS it may lag the server until the attribute cache expires. */
    static long cachedSize(int fd) throws IOException {
        long size = cachedSize0(fd);
        if (size < 0) throw new IOException("statx failed with errno " + -size);
        return size;
    }

    /** One pread of up to {@code length} bytes into a direct buffer; a short count marks the end of file it observed. */
    static int pread(int fd, ByteBuffer buffer, int offset, int length, long position) throws IOException {
        int n = pread0(fd, buffer, offset, length, position);
        if (n == -22) throw new UnalignedException();
        if (n < 0) throw new IOException("pread(O_DIRECT) failed with errno " + -n);
        return n;
    }

    static void close(int fd) throws IOException {
        int result = close0(fd);
        if (result < 0) throw new IOException("close failed with errno " + -result);
    }

    /** The file system refused an unaligned direct read (EINVAL). */
    static final class UnalignedException extends IOException {
        UnalignedException() { super("Unaligned direct read refused"); }
    }

    private static native int openDirect0(String path);
    private static native int openBuffered0(String path);
    private static native long cachedSize0(int fd);
    private static native int pread0(int fd, ByteBuffer buffer, int offset, int length, long position);
    private static native int close0(int fd);
}
