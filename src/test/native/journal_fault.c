/* Test-only syscall boundary pauses; never linked into a production artifact. */
#define _GNU_SOURCE
#include <dlfcn.h>
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <signal.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

static atomic_int fired;
static atomic_int seen;
static int matches(const char *value, const char *name) {
    const char *expected = getenv(name);
    return expected && value && !strcmp(value, expected);
}

static int armed(void) {
    const char *path = getenv("RELIVE_TEST_ARM");
    return path && access(path, F_OK) == 0;
}

static void pause_here(const char *stage) {
    const char *path = getenv("RELIVE_TEST_PAUSED");
    if (!path) _exit(120);
    int fd = open(path, O_WRONLY | O_CREAT | O_EXCL, 0600);
    if (fd < 0 || write(fd, stage, strlen(stage)) != (ssize_t)strlen(stage) || fsync(fd)) _exit(121);
    if (close(fd) || raise(SIGSTOP)) _exit(122);
    const char *resume = getenv("RELIVE_TEST_RESUME");
    if (!resume) _exit(125);
    // A process-directed stop can reach another JVM thread first; require an explicit continuation too.
    while (access(resume, F_OK)) {
        if (errno != ENOENT) _exit(126);
        usleep(10000);
    }
}

ssize_t pwrite64(int fd, const void *buffer, size_t count, off64_t offset) {
    ssize_t (*original)(int, const void *, size_t, off64_t) = dlsym(RTLD_NEXT, "pwrite64");
    if (!original) _exit(123);
    if (matches("prefix", "RELIVE_TEST_MODE") && count > 1 && offset >= 8 && !atomic_load(&fired)) {
        char link[64], path[PATH_MAX];
        snprintf(link, sizeof(link), "/proc/self/fd/%d", fd);
        ssize_t length = readlink(link, path, sizeof(path) - 1);
        if (length >= 0) {
            path[length] = 0;
            if (matches(path, "RELIVE_TEST_JOURNAL") && armed() && !atomic_exchange(&fired, 1)) {
                ssize_t written = original(fd, buffer, count / 2, offset);
                if (written <= 0 || fsync(fd)) _exit(124);
                pause_here("journal-prefix-written-and-forced");
                return written;
            }
        }
    }
    return original(fd, buffer, count, offset);
}

static int select_rename(const char *to) {
    if (!atomic_load(&fired) && matches(to, "RELIVE_TEST_RENAME") && armed()) {
        const char *skip = getenv("RELIVE_TEST_SKIP");
        int occurrence = atomic_fetch_add(&seen, 1);
        return occurrence == (skip ? atoi(skip) : 0) && !atomic_exchange(&fired, 1);
    }
    return 0;
}

int rename(const char *from, const char *to) {
    int (*original)(const char *, const char *) = dlsym(RTLD_NEXT, "rename");
    if (!original) _exit(123);
    int selected = select_rename(to);
    if (selected && matches("before", "RELIVE_TEST_MODE")) pause_here("before-rename");
    int result = original(from, to);
    int saved = errno;
    if (selected && !result && matches("after", "RELIVE_TEST_MODE")) pause_here("after-rename-before-directory-force");
    errno = saved;
    return result;
}

int renameat(int from_fd, const char *from, int to_fd, const char *to) {
    int (*original)(int, const char *, int, const char *) = dlsym(RTLD_NEXT, "renameat");
    if (!original) _exit(123);
    char link[64], parent[PATH_MAX], target[PATH_MAX];
    const char *resolved = to;
    if (to[0] != '/' && to_fd != AT_FDCWD) {
        snprintf(link, sizeof(link), "/proc/self/fd/%d", to_fd);
        ssize_t length = readlink(link, parent, sizeof(parent) - 1);
        if (length >= 0) {
            parent[length] = 0;
            int count = snprintf(target, sizeof(target), "%s/%s", parent, to);
            if (count > 0 && count < (int) sizeof(target)) resolved = target;
        }
    }
    int selected = select_rename(resolved);
    if (selected && matches("before", "RELIVE_TEST_MODE")) pause_here("before-rename");
    int result = original(from_fd, from, to_fd, to);
    int saved = errno;
    if (selected && !result && matches("after", "RELIVE_TEST_MODE")) pause_here("after-rename-before-directory-force");
    errno = saved;
    return result;
}

int unlink(const char *path) {
    int (*original)(const char *) = dlsym(RTLD_NEXT, "unlink");
    if (!original) _exit(123);
    const char *parent = getenv("RELIVE_TEST_UNLINK_PARENT");
    size_t length = strlen(path);
    if (parent && matches("unlink", "RELIVE_TEST_MODE") && !atomic_load(&fired)
            && !strncmp(path, parent, strlen(parent)) && path[strlen(parent)] == '/'
            && length > 4 && !strcmp(path + length - 4, ".sst") && armed()
            && !atomic_exchange(&fired, 1))
        pause_here("uploaded-output-before-staging-delete");
    return original(path);
}
