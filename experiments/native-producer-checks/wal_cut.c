// Linux/glibc Rust std + object_store 0.14.2 syscall witness. Only the real
// producer gets this preload. A stop is injection; a successful RTLD_NEXT
// call is not. Never return a fabricated I/O result to the provider.
#define _GNU_SOURCE
#include <dlfcn.h>
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <limits.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#define SLOT "1000000000000000000000000000000000000000000000000000000000000000.arrow"

static int hex_lower(char c) { return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f'); }

static const char *match_stage(const char *stage, char canon[PATH_MAX]) {
    const char *gate = getenv("TRACING_LANCE_WAL_CRASH_CHECK");
    const char *root = getenv("TL_WAL_CUT_CASE");
    const char *cut = getenv("TL_WAL_CUT_MODE");
    char path[PATH_MAX];
    struct stat st;
    if (!gate || strcmp(gate, "1") || !root || root[0] != '/' || !cut ||
        (strcmp(cut, "before-link") && strcmp(cut, "before-unlink") && strcmp(cut, "observe")) ||
        lstat(root, &st) || !S_ISDIR(st.st_mode) || (st.st_mode & 0777) != 0700 || st.st_uid != geteuid())
        return NULL;

    // The child writes its own registered run into a create-new arm file.
    int len = snprintf(path, sizeof path, "%s/arm", root);
    if (len < 0 || (size_t)len >= sizeof path) return NULL;
    int fd = open(path, O_RDONLY | O_NOFOLLOW | O_CLOEXEC | O_NONBLOCK);
    if (fd < 0) return NULL;
    char run[38];
    ssize_t n = fstat(fd, &st) || !S_ISREG(st.st_mode) || st.st_uid != geteuid()
        ? -1 : read(fd, run, sizeof run);
    close(fd);
    if (n != 36) return NULL;
    for (int i = 0; i < 36; i++) {
        if (i == 8 || i == 13 || i == 18 || i == 23) {
            if (run[i] != '-') return NULL;
        } else if (!hex_lower(run[i])) return NULL;
    }
    run[36] = 0;
    len = snprintf(canon, PATH_MAX, "%s/events.lance/_mem_wal/%s/wal/%s", root, run, SLOT);
    if (len < 0 || len >= PATH_MAX || strncmp(stage, canon, len)) return NULL;
    const char *suffix = stage + len;
    if (strlen(suffix) != 37 || strncmp(suffix, ".tmp.", 5)) return NULL;
    for (int i = 5; i < 37; i++) if (!hex_lower(suffix[i])) return NULL;
    return cut;
}

static void witness(const char *event, const char *stage, const char *canon, unsigned links) {
    struct stat a, b;
    if (lstat(stage, &a) || !S_ISREG(a.st_mode) || a.st_nlink != links || a.st_size <= 0 ||
        (links == 1 ? lstat(canon, &b) != -1 || errno != ENOENT
                    : lstat(canon, &b) || !S_ISREG(b.st_mode) || b.st_dev != a.st_dev ||
                        b.st_ino != a.st_ino || b.st_nlink != a.st_nlink || b.st_size != a.st_size)) {
        dprintf(STDERR_FILENO, "SHIM invalid witness at %s\n", event);
        _exit(91);
    }
    dprintf(STDERR_FILENO, "%s dev=%ju ino=%ju links=%ju bytes=%jd stage=%s canon=%s\n",
        event, (uintmax_t)a.st_dev, (uintmax_t)a.st_ino, (uintmax_t)a.st_nlink, (intmax_t)a.st_size,
        stage, canon);
}

static void stop(void) {
    // Successful tests kill the stopped child from the parent; never resume it.
    if (raise(SIGSTOP)) _exit(92);
    _exit(93);
}

int linkat(int fromfd, const char *from, int tofd, const char *to, int flags) {
    int (*real)(int, const char *, int, const char *, int) = dlsym(RTLD_NEXT, "linkat");
    if (!real) _exit(94);
    char canon[PATH_MAX];
    const char *cut = fromfd == AT_FDCWD && tofd == AT_FDCWD && flags == 0 ? match_stage(from, canon) : NULL;
    if (cut && strcmp(to, canon)) cut = NULL;
    if (cut && !strcmp(cut, "before-link")) {
        witness("INJECT SIGSTOP before linkat (real linkat NOT CALLED)", from, to, 1);
        stop();
    }
    int rc = real(fromfd, from, tofd, to, flags);
    int saved = errno;
    if (cut && rc == 0) witness("REAL linkat returned 0", from, to, 2);
    errno = saved;
    return rc;
}

static int before_unlink(const char *method, const char *path, char canon[PATH_MAX]) {
    const char *cut = match_stage(path, canon);
    if (cut && !strcmp(cut, "before-unlink")) {
        char event[100];
        snprintf(event, sizeof event, "INJECT SIGSTOP before %s (real %s NOT CALLED)", method, method);
        witness(event, path, canon, 2);
        stop();
    }
    return cut && !strcmp(cut, "observe");
}

static void after_unlink(const char *method, int rc, const char *stage, const char *canon) {
    struct stat a, b;
    if (rc || lstat(stage, &a) != -1 || errno != ENOENT || lstat(canon, &b) || b.st_nlink != 1) _exit(95);
    dprintf(STDERR_FILENO, "REAL %s returned 0 dev=%ju ino=%ju links=1 bytes=%jd stage=%s canon=%s\n",
        method, (uintmax_t)b.st_dev, (uintmax_t)b.st_ino, (intmax_t)b.st_size, stage, canon);
}

int unlink(const char *path) {
    int (*real)(const char *) = dlsym(RTLD_NEXT, "unlink");
    if (!real) _exit(94);
    char canon[PATH_MAX];
    int observe = before_unlink("unlink", path, canon);
    int rc = real(path);
    int saved = errno;
    if (observe) after_unlink("unlink", rc, path, canon);
    errno = saved;
    return rc;
}

int unlinkat(int fd, const char *path, int flags) {
    int (*real)(int, const char *, int) = dlsym(RTLD_NEXT, "unlinkat");
    if (!real) _exit(94);
    char canon[PATH_MAX];
    int observe = fd == AT_FDCWD && flags == 0 && before_unlink("unlinkat", path, canon);
    int rc = real(fd, path, flags);
    int saved = errno;
    if (observe) after_unlink("unlinkat", rc, path, canon);
    errno = saved;
    return rc;
}
