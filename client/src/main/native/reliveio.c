/*
 * Uncached reads for the Relive client. Java's ExtendedOpenOption.DIRECT requires the file position, length and buffer
 * address to be multiples of the file system's reported block size (statvfs f_frsize), which NFS reports as wsize,
 * typically 1 MiB; the Linux NFS client itself accepts unaligned O_DIRECT reads. These calls read exactly the requested
 * range. A file system that does require alignment answers EINVAL, and the Java side then aligns to 4 KiB.
 * Every function returns a nonnegative result or -errno; it never throws.
 */
#define _GNU_SOURCE
#include <jni.h>
#include <errno.h>
#include <fcntl.h>
#include <unistd.h>
#include <sys/stat.h>

JNIEXPORT jint JNICALL Java_org_relive_NativeIo_openDirect0(JNIEnv *env, jclass type __attribute__((unused)), jstring path) {
    const char *name = (*env)->GetStringUTFChars(env, path, NULL);
    if (name == NULL) return -ENOMEM;
    int fd;
    do { fd = open(name, O_RDONLY | O_DIRECT | O_CLOEXEC); } while (fd < 0 && errno == EINTR);
    int error = errno;
    (*env)->ReleaseStringUTFChars(env, path, name);
    return fd < 0 ? -error : fd;
}

/* One pread into buffer[offset, offset + length) at file position; a short count is the end of file it observed. */
JNIEXPORT jint JNICALL Java_org_relive_NativeIo_pread0(JNIEnv *env, jclass type __attribute__((unused)), jint fd, jobject buffer, jint offset,
                                                      jint length, jlong position) {
    char *base = (*env)->GetDirectBufferAddress(env, buffer);
    jlong capacity = (*env)->GetDirectBufferCapacity(env, buffer);
    if (base == NULL || offset < 0 || length < 0 || (jlong) offset + length > capacity || position < 0) return -EINVAL;
    ssize_t n;
    do { n = pread(fd, base + offset, (size_t) length, (off_t) position); } while (n < 0 && errno == EINTR);
    return n < 0 ? -errno : (jint) n;
}

JNIEXPORT jint JNICALL Java_org_relive_NativeIo_close0(JNIEnv *env __attribute__((unused)), jclass type __attribute__((unused)), jint fd) {
    return close(fd) < 0 ? -errno : 0;
}

/* A buffered read-only descriptor: reads and attributes come from this host's page and attribute caches. */
JNIEXPORT jint JNICALL Java_org_relive_NativeIo_openBuffered0(JNIEnv *env, jclass type __attribute__((unused)), jstring path) {
    const char *name = (*env)->GetStringUTFChars(env, path, NULL);
    if (name == NULL) return -ENOMEM;
    int fd;
    do { fd = open(name, O_RDONLY | O_CLOEXEC); } while (fd < 0 && errno == EINTR);
    int error = errno;
    (*env)->ReleaseStringUTFChars(env, path, name);
    return fd < 0 ? -error : fd;
}

/*
 * The file size as this host caches it: statx asks for STATX_SIZE only, with AT_STATX_SYNC_AS_STAT. Unlike fstat, which
 * asks for timestamps too, it neither waits for this host's dirty pages of the file to be written back nor forces a
 * GETATTR while the cached attributes are valid (acregmin..acregmax on NFS).
 */
JNIEXPORT jlong JNICALL Java_org_relive_NativeIo_cachedSize0(JNIEnv *env __attribute__((unused)), jclass type __attribute__((unused)), jint fd) {
    struct statx attributes;
    if (statx(fd, "", AT_EMPTY_PATH | AT_STATX_SYNC_AS_STAT, STATX_SIZE, &attributes) < 0) return -errno;
    if (!(attributes.stx_mask & STATX_SIZE)) return -EIO;
    return (jlong) attributes.stx_size;
}
