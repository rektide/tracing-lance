// Test-only Linux/glibc witness for the CLI's own local object-store open
// and stdout writes. Only test children receive LD_PRELOAD and the private
// supervisor socket. In particular, the owner never runs under this shim.
// Results come from the actual libc calls. The explicit stale control replaces
// the measured fd just before the first body read to force a real EBADF.
#define _GNU_SOURCE
#include <dlfcn.h>
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <stdbool.h>
#include <stdarg.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/un.h>
#include <unistd.h>

static const char *mode;
static const char *target;
static const char *socket_path;
static struct stat pipe_id;
static atomic_bool armed = true;
static atomic_int pipe_gate = -1;
static atomic_int read_gate = -1;
static atomic_int opened_fd = -1;

static void fail(void) { _exit(93); }

__attribute__((constructor)) static void configure(void) {
    socket_path = getenv("TL_TAIL_SHIM_SOCKET");
    const char *requested = getenv("TL_TAIL_SHIM_MODE");
    if (!socket_path || socket_path[0] != '/' || !requested) return;
    struct stat sock;
    if (lstat(socket_path, &sock) || !S_ISSOCK(sock.st_mode) || sock.st_uid != geteuid()) fail();
    if (!strcmp(requested, "before") || !strcmp(requested, "after") || !strcmp(requested, "stale")) {
        target = getenv("TL_TAIL_SHIM_TARGET");
        if (!target || target[0] != '/' || !strstr(target, "/_mem_wal/") || !strstr(target, "/wal/")) fail();
    } else if (!strcmp(requested, "pipe-drain") || !strcmp(requested, "pipe-kill") || !strcmp(requested, "pipe-epipe")) {
        if (fstat(STDOUT_FILENO, &pipe_id) || !S_ISFIFO(pipe_id.st_mode) || fcntl(STDOUT_FILENO, F_SETPIPE_SZ, 4096) != 4096) fail();
    } else {
        fail();
    }
    mode = requested;
}

static int supervisor(void) {
    struct sockaddr_un addr = { .sun_family = AF_UNIX };
    if (strlen(socket_path) >= sizeof addr.sun_path) fail();
    strcpy(addr.sun_path, socket_path);
    int fd = socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (fd < 0 || connect(fd, (const struct sockaddr *)&addr, sizeof addr)) fail();
    return fd;
}

static void report(int fd, const char *fmt, ...) {
    char buffer[256];
    va_list args;
    va_start(args, fmt);
    int len = vsnprintf(buffer, sizeof buffer, fmt, args);
    va_end(args);
    if (len < 0 || (size_t)len >= sizeof buffer || send(fd, buffer, len, MSG_NOSIGNAL) != len) fail();
}

static void park(int fd) {
    char c;
    if (recv(fd, &c, 1, 0) != 1 || c != 'G') fail();
}

static int open_gate(const char *path, int flags) {
    if (!target || strcmp(target, path) || (flags & O_ACCMODE) != O_RDONLY || !atomic_exchange(&armed, false)) return -1;
    int gate = supervisor();
    if (!strcmp(mode, "before")) {
        struct stat st;
        if (lstat(path, &st) || !S_ISREG(st.st_mode) || st.st_nlink != 1 || st.st_size <= 0) fail();
        report(gate, "BEFORE_OPEN dev=%ju ino=%ju links=1 bytes=%jd\n", (uintmax_t)st.st_dev, (uintmax_t)st.st_ino, (intmax_t)st.st_size);
        park(gate);
    }
    return gate;
}

static void open_reply(int gate, int fd, int saved) {
    if (gate < 0) return;
    if (!strcmp(mode, "before")) {
        report(gate, "OPEN_RESULT rc=%d errno=%d\n", fd, fd < 0 ? saved : 0);
    } else {
        struct stat st;
        if (fd < 0 || fstat(fd, &st) || !S_ISREG(st.st_mode) || st.st_nlink != 1 || st.st_size <= 0) fail();
        report(gate, "AFTER_OPEN dev=%ju ino=%ju links=1 bytes=%jd fd=%d\n", (uintmax_t)st.st_dev, (uintmax_t)st.st_ino, (intmax_t)st.st_size, fd);
        park(gate);
        if (fstat(fd, &st) || st.st_nlink != 0) fail();
        report(gate, "UNLINKED_FD dev=%ju ino=%ju links=0 bytes=%jd\n", (uintmax_t)st.st_dev, (uintmax_t)st.st_ino, (intmax_t)st.st_size);
        atomic_store(&read_gate, gate);
        atomic_store(&opened_fd, fd);
        return; // witness the actual provider's body read on this fd too
    }
    close(gate);
}

#define DO_OPEN(method, prefix, args)                           \
    mode_t permissions = 0;                                    \
    if ((flags & O_CREAT) || (flags & O_TMPFILE) == O_TMPFILE) { \
        va_list ap;                                            \
        va_start(ap, flags);                                   \
        permissions = va_arg(ap, mode_t);                      \
        va_end(ap);                                            \
    }                                                          \
    int (*real) prefix = dlsym(RTLD_NEXT, #method);               \
    if (!real) fail();                                         \
    int gate = open_gate(path, flags);                         \
    int fd = real args;                                        \
    int saved = errno;                                         \
    open_reply(gate, fd, saved);                               \
    errno = saved;                                             \
    return fd

int open64(const char *path, int flags, ...) {
    DO_OPEN(open64, (const char *, int, ...), (path, flags, permissions));
}
int open(const char *path, int flags, ...) {
    DO_OPEN(open, (const char *, int, ...), (path, flags, permissions));
}
int openat64(int dirfd, const char *path, int flags, ...) {
    DO_OPEN(openat64, (int, const char *, int, ...), (dirfd, path, flags, permissions));
}
int openat(int dirfd, const char *path, int flags, ...) {
    DO_OPEN(openat, (int, const char *, int, ...), (dirfd, path, flags, permissions));
}

static int prepare_read(int fd) {
    if (fd != atomic_load(&opened_fd)) return -1;
    int gate = atomic_exchange(&read_gate, -1);
    if (gate >= 0 && !strcmp(mode, "stale")) {
        // Keep the number owned by the Rust File (including its eventual
        // close) but make the first body read fail, not its original open or
        // metadata operation. The original unlinked inode is now closed.
        int unreadable = open("/dev/null", O_WRONLY | O_CLOEXEC);
        if (unreadable < 0 || dup3(unreadable, fd, O_CLOEXEC) != fd || close(unreadable)) fail();
    }
    return gate;
}

static void body_read(int fd, int gate, ssize_t rc, int saved) {
    if (gate < 0) return;
    if (!strcmp(mode, "stale")) {
        if (rc != -1 || saved != EBADF) fail();
        report(gate, "READ_STALE_FD rc=%zd errno=%d\n", rc, saved);
    } else {
        struct stat st;
        if (rc <= 0 || fstat(fd, &st) || st.st_nlink != 0) fail();
        report(gate, "READ_UNLINKED_FD dev=%ju ino=%ju read=%zd\n", (uintmax_t)st.st_dev, (uintmax_t)st.st_ino, rc);
    }
    close(gate);
}

#define READ_BODY(method, extra, args)               \
    ssize_t (*real)(int, void *, size_t extra) = dlsym(RTLD_NEXT, #method); \
    if (!real) fail();                              \
    int gate = prepare_read(fd);                    \
    ssize_t rc = real args;                         \
    int saved = errno;                              \
    body_read(fd, gate, rc, saved);                 \
    errno = saved;                                  \
    return rc

#define WITH_OFFSET(type) , type
ssize_t pread64(int fd, void *buf, size_t count, off64_t offset) {
    READ_BODY(pread64, WITH_OFFSET(off64_t), (fd, buf, count, offset));
}
ssize_t pread(int fd, void *buf, size_t count, off_t offset) {
    READ_BODY(pread, WITH_OFFSET(off_t), (fd, buf, count, offset));
}
ssize_t read(int fd, void *buf, size_t count) {
    READ_BODY(read, , (fd, buf, count));
}

ssize_t write(int fd, const void *buf, size_t count) {
    ssize_t (*real)(int, const void *, size_t) = dlsym(RTLD_NEXT, "write");
    if (!real) fail();
    struct stat st;
    bool stdout_pipe = mode && !target && !fstat(fd, &st) && st.st_dev == pipe_id.st_dev && st.st_ino == pipe_id.st_ino;
    if (stdout_pipe && count > 4096 && atomic_exchange(&armed, false)) {
        int gate = supervisor();
        atomic_store(&pipe_gate, gate);
        report(gate, "WRITE_ENTER capacity=%d requested=%zu\n", fcntl(fd, F_GETPIPE_SZ), count);
    }
    ssize_t rc = real(fd, buf, count);
    int saved = errno;
    int gate = atomic_load(&pipe_gate);
    if (stdout_pipe && gate >= 0) {
        if (rc >= 0 && (size_t)rc < count) report(gate, "WRITE_SHORT written=%zd\n", rc);
        if (rc < 0 && saved != EINTR) report(gate, "WRITE_ERROR errno=%d\n", saved);
    }
    errno = saved;
    return rc;
}
