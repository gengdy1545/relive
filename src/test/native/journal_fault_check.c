#define _GNU_SOURCE
#include <fcntl.h>
#include <stdio.h>
#include <string.h>
#include <unistd.h>

int main(int argc, char **argv) {
    if (argc != 3 || chdir(argv[1])) return 1;
    int directory = open(".", O_RDONLY | O_DIRECTORY), result;
    if (directory < 0) return 2;
    if (!strcmp(argv[2], "prefix")) {
        int file = open("journal", O_RDWR);
        const char *data = "abcdefghijklmnop";
        if (file < 0) return 3;
        size_t at = 0;
        while (at < 16) {
            ssize_t count = pwrite64(file, data + at, 16 - at, 8 + at);
            if (count <= 0) return 4;
            at += count;
        }
        result = fsync(file); close(file);
    } else if (!strcmp(argv[2], "renameat")) {
        result = renameat(directory, "pending", directory, "journal.end");
    } else {
        char target[4096];
        if (snprintf(target, sizeof(target), "%s/%s", argv[1],
                !strcmp(argv[2], "unlink") ? "output.sst" : "journal.end") >= (int) sizeof(target)) return 5;
        result = !strcmp(argv[2], "unlink") ? unlink(target) : rename("pending", target);
    }
    if (result || fsync(directory)) return 6;
    close(directory);
    int done = open("done", O_CREAT | O_EXCL | O_WRONLY, 0600);
    if (done < 0) return 7;
    return close(done);
}
