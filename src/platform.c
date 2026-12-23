#ifndef _DEFAULT_SOURCE
#define _DEFAULT_SOURCE
#endif

#include "platform.h"

#include <stdlib.h>

#ifndef _WIN32

#include <dirent.h>
#include <sys/file.h>
#include <sys/stat.h>

int socket_close(int fd) { return close(fd); }

int socket_set_blocking(int fd, int blocking) {
    int flags = fcntl(fd, F_GETFL, 0);

    if (flags < 0)
        return -1;

    flags = blocking ? flags & ~O_NONBLOCK : flags | O_NONBLOCK;
    return fcntl(fd, F_SETFL, flags) < 0 ? -1 : 0;
}

int socket_keep_private(int fd) {
    return fcntl(fd, F_SETFD, FD_CLOEXEC) < 0 ? -1 : 0;
}

int socket_pair(int pair[2]) {
    return socketpair(AF_UNIX, SOCK_STREAM, 0, pair);
}

int wake_open(int fds[2]) {
    if (pipe(fds) < 0)
        return -1;

    for (int i = 0; i < 2; i++) {
        socket_keep_private(fds[i]);
        socket_set_blocking(fds[i], 0);
    }

    return 0;
}

void wake_send(const int fds[2]) {
    // if the pipe is full then it is already awake
    ssize_t written = write(fds[1], "x", 1);

    (void)written;
}

void wake_clear(const int fds[2]) {
    char ignored[64];

    while (read(fds[0], ignored, sizeof(ignored)) > 0)
        ;
}

void wake_close(const int fds[2]) {
    close(fds[0]);
    close(fds[1]);
}

int file_open(const char *path, int flags) {
    return open(path, flags | O_CLOEXEC, 0600);
}

FILE *file_open_read(const char *path) { return fopen(path, "rb"); }

ssize_t file_write(int fd, const char *data, size_t length) {
    return write(fd, data, length);
}

int file_sync(int fd) {
#ifdef F_FULLFSYNC
    // fsync of macos leaves the data in the cache of the disk
    if (fcntl(fd, F_FULLFSYNC) == 0)
        return 0;
#endif
    return fsync(fd);
}

int file_close(int fd) { return close(fd); }
int file_lock(int fd) { return flock(fd, LOCK_EX | LOCK_NB); }
int file_delete(const char *path) { return unlink(path); }
int file_rename(const char *from, const char *to) { return rename(from, to); }
int file_link(const char *path, const char *name) { return link(path, name); }

int directory_create(const char *path) {
    return mkdir(path, 0700) < 0 && errno != EEXIST ? -1 : 0;
}

int directory_open(const char *path) {
    return open(path, O_RDONLY | O_CLOEXEC);
}

struct Listing {
    DIR *directory;
};

Listing *listing_open(const char *path) {
    Listing *listing = malloc(sizeof(*listing));

    if (listing == NULL)
        return NULL;

    listing->directory = opendir(path);
    if (listing->directory == NULL) {
        int saved = errno;

        free(listing);
        errno = saved;
        return NULL;
    }

    return listing;
}

const char *listing_next(Listing *listing) {
    errno = 0;

    struct dirent *entry = readdir(listing->directory);

    return entry != NULL ? entry->d_name : NULL;
}

void listing_close(Listing *listing) {
    closedir(listing->directory);
    free(listing);
}

#else

#include <direct.h>
#include <fcntl.h>
#include <io.h>
#include <limits.h>
#include <pthread.h>
#include <stdint.h>
#include <sys/stat.h>
#include <wchar.h>

// names in parentheses are the real functions, the macros are not used for them

// --- errors ---

static const struct {
    int windows;
    int posix;
    const char *text;
} socket_errors[] = {
    {WSAEWOULDBLOCK, EWOULDBLOCK, "operation would block"},
    {WSAEINPROGRESS, EINPROGRESS, "operation in progress"},
    {WSAEINTR, EINTR, "interrupted"},
    {WSAEBADF, EBADF, "bad file descriptor"},
    {WSAEACCES, EACCES, "permission denied"},
    {WSAEINVAL, EINVAL, "invalid argument"},
    {WSAEMFILE, EMFILE, "too many open files"},
    {WSAENOTSOCK, ENOTSOCK, "not a socket"},
    {WSAENOPROTOOPT, ENOPROTOOPT, "protocol not available"},
    {WSAEADDRINUSE, EADDRINUSE, "address already in use"},
    {WSAEADDRNOTAVAIL, EADDRNOTAVAIL, "address not available"},
    {WSAENETDOWN, ENETDOWN, "network is down"},
    {WSAENETUNREACH, ENETUNREACH, "network unreachable"},
    {WSAENETRESET, ENETRESET, "connection aborted by network"},
    {WSAECONNABORTED, ECONNABORTED, "connection aborted"},
    {WSAECONNRESET, ECONNRESET, "connection reset by peer"},
    {WSAENOBUFS, ENOBUFS, "no buffer space available"},
    {WSAENOTCONN, ENOTCONN, "not connected"},
    {WSAESHUTDOWN, EPIPE, "broken pipe"},
    {WSAETIMEDOUT, ETIMEDOUT, "connection timed out"},
    {WSAECONNREFUSED, ECONNREFUSED, "connection refused"},
    {WSAEHOSTUNREACH, EHOSTUNREACH, "host unreachable"},
};

#define ERROR_COUNT (sizeof(socket_errors) / sizeof(socket_errors[0]))

static int to_posix(int error) {
    for (size_t i = 0; i < ERROR_COUNT; i++) {
        if (socket_errors[i].windows == error)
            return socket_errors[i].posix;
    }

    return EIO;
}

const char *windows_strerror(int error) {
    for (size_t i = 0; i < ERROR_COUNT; i++) {
        if (socket_errors[i].posix == error)
            return socket_errors[i].text;
    }

    return (strerror)(error);
}

// for what returns 0, or SOCKET_ERROR
static int check(int result) {
    if (result != SOCKET_ERROR)
        return result;

    errno = to_posix(WSAGetLastError());
    return -1;
}

static int check_file(BOOL is_done) {
    if (is_done)
        return 0;

    switch (GetLastError()) {
    case ERROR_FILE_NOT_FOUND:
    case ERROR_PATH_NOT_FOUND:
        errno = ENOENT;
        break;
    case ERROR_FILE_EXISTS:
    case ERROR_ALREADY_EXISTS:
        errno = EEXIST;
        break;
    case ERROR_ACCESS_DENIED:
    case ERROR_SHARING_VIOLATION:
        errno = EACCES;
        break;
    case ERROR_LOCK_VIOLATION:
    case ERROR_IO_PENDING:
        errno = EAGAIN;
        break;
    case ERROR_DISK_FULL:
        errno = ENOSPC;
        break;
    default:
        errno = EIO;
    }

    return -1;
}

// --- sockets ---

static pthread_once_t started = PTHREAD_ONCE_INIT;

static void start_sockets(void) {
    WSADATA data;

    // if it fails then socket fails too
    WSAStartup(MAKEWORD(2, 2), &data);
}

static int to_fd(SOCKET opened) {
    if (opened == INVALID_SOCKET)
        return check(SOCKET_ERROR);

    int fd = (int)opened;

    socket_keep_private(fd);
    return fd;
}

int windows_socket(int family, int type, int protocol) {
    pthread_once(&started, start_sockets);
    return to_fd((socket)(family, type, protocol));
}

int windows_accept(int fd, struct sockaddr *address, socklen_t *length) {
    return to_fd((accept)((SOCKET)fd, address, length));
}

static int is_loopback(const struct sockaddr *address) {
    if (address->sa_family == AF_INET)
        return (ntohl(((const struct sockaddr_in *)address)->sin_addr.s_addr) >>
                24) == 127;

    return address->sa_family == AF_INET6 &&
           IN6_IS_ADDR_LOOPBACK(
               &((const struct sockaddr_in6 *)address)->sin6_addr);
}

int windows_connect(int fd, const struct sockaddr *address, socklen_t length) {
    // windows tries a refused connection again for 2 seconds. "localhost" is
    // first ::1 and server is not there, so everybody would wait. these are
    // SIO_TCP_INITIAL_RTO and "no retransmissions", older headers do not have
    // them. it is only slower if this fails.
    if (is_loopback(address)) {
        struct {
            USHORT round_trip;
            UCHAR retransmissions;
        } initial = {(USHORT)-2, (UCHAR)-2};
        DWORD ignored = 0;

        WSAIoctl((SOCKET)fd, _WSAIOW(IOC_VENDOR, 17), &initial, sizeof(initial),
                 NULL, 0, &ignored, NULL, NULL);
    }

    int result = check((connect)((SOCKET)fd, address, length));

    if (result < 0 && errno == EWOULDBLOCK)
        errno = EINPROGRESS;
    return result;
}

int windows_bind(int fd, const struct sockaddr *address, socklen_t length) {
    return check((bind)((SOCKET)fd, address, length));
}

int windows_listen(int fd, int backlog) {
    return check((listen)((SOCKET)fd, backlog));
}

int windows_shutdown(int fd, int how) {
    return check((shutdown)((SOCKET)fd, how));
}

int windows_setsockopt(int fd, int level, int name, const void *value,
                       socklen_t length) {
    return check((setsockopt)((SOCKET)fd, level, name, value, length));
}

int windows_getsockopt(int fd, int level, int name, void *value,
                       socklen_t *length) {
    int result = check((getsockopt)((SOCKET)fd, level, name, value, length));

    if (result == 0 && level == SOL_SOCKET && name == SO_ERROR) {
        int *error = value;

        if (*error != 0)
            *error = to_posix(*error);
    }
    return result;
}

ssize_t windows_recv(int fd, void *data, size_t length, int flags) {
    return check((recv)((SOCKET)fd, data,
                      length > INT_MAX ? INT_MAX : (int)length, flags));
}

ssize_t windows_send(int fd, const void *data, size_t length, int flags) {
    return check((send)((SOCKET)fd, data,
                      length > INT_MAX ? INT_MAX : (int)length, flags));
}

#define POLL_MAX 128

// WSAPoll fails if there is nothing to wait for, and it does not like negative
// descriptors. big lists are for event.c, that one does not come here.
int windows_poll(struct pollfd *fds, nfds_t count, int timeout_ms) {
    WSAPOLLFD list[POLL_MAX];
    ULONG used = 0;

    if (count > POLL_MAX) {
        errno = EINVAL;
        return -1;
    }

    for (nfds_t i = 0; i < count; i++) {
        fds[i].revents = 0;
        if (fds[i].fd < 0)
            continue;

        list[used].fd = (SOCKET)fds[i].fd;
        list[used].events = fds[i].events;
        list[used].revents = 0;
        used++;
    }

    if (used == 0) {
        Sleep(timeout_ms < 0 ? INFINITE : (DWORD)timeout_ms);
        return 0;
    }

    int ready = check(WSAPoll(list, used, timeout_ms));

    if (ready <= 0)
        return ready;

    used = 0;
    for (nfds_t i = 0; i < count; i++) {
        if (fds[i].fd >= 0)
            fds[i].revents = list[used++].revents;
    }

    return ready;
}

int socket_close(int fd) { return check(closesocket((SOCKET)fd)); }

int socket_set_blocking(int fd, int blocking) {
    u_long mode = blocking ? 0 : 1;

    return check(ioctlsocket((SOCKET)fd, (long)FIONBIO, &mode));
}

int socket_keep_private(int fd) {
    return check_file(SetHandleInformation((HANDLE)(intptr_t)fd,
                                           HANDLE_FLAG_INHERIT, 0));
}

static int bind_loopback(int fd, struct sockaddr_in *address) {
    int length = sizeof(*address);

    *address = (struct sockaddr_in){0};
    address->sin_family = AF_INET;
    address->sin_addr.s_addr = htonl(INADDR_LOOPBACK);

    return check((bind)((SOCKET)fd, (struct sockaddr *)address, length)) < 0 ||
                   check(getsockname((SOCKET)fd, (struct sockaddr *)address,
                                     &length)) < 0
               ? -1
               : 0;
}

// windows does not have socketpair, tcp over loopback is the same thing for us
int socket_pair(int pair[2]) {
    struct sockaddr_in address, ours, other;
    int length = sizeof(ours);
    int on = 1;
    int listener = windows_socket(AF_INET, SOCK_STREAM, 0);

    pair[0] = pair[1] = -1;

    if (listener < 0 || bind_loopback(listener, &address) < 0 ||
        windows_listen(listener, 1) < 0)
        goto fail;

    pair[0] = windows_socket(AF_INET, SOCK_STREAM, 0);
    if (pair[0] < 0 ||
        windows_connect(pair[0], (struct sockaddr *)&address,
                        sizeof(address)) < 0 ||
        check(getsockname((SOCKET)pair[0], (struct sockaddr *)&ours,
                          &length)) < 0)
        goto fail;

    // another program can connect before us
    while (pair[1] < 0) {
        length = sizeof(other);
        pair[1] = windows_accept(listener, (struct sockaddr *)&other, &length);
        if (pair[1] < 0)
            goto fail;

        if (other.sin_port != ours.sin_port ||
            other.sin_addr.s_addr != ours.sin_addr.s_addr) {
            socket_close(pair[1]);
            pair[1] = -1;
        }
    }

    socket_close(listener);
    for (int i = 0; i < 2; i++)
        windows_setsockopt(pair[i], IPPROTO_TCP, TCP_NODELAY, &on, sizeof(on));
    return 0;

fail:;
    int saved = errno;

    if (listener >= 0)
        socket_close(listener);
    if (pair[0] >= 0)
        socket_close(pair[0]);
    errno = saved;
    return -1;
}

// one udp socket that is connected to itself, pipes do not work with WSAPoll
int wake_open(int fds[2]) {
    struct sockaddr_in address;
    int fd = windows_socket(AF_INET, SOCK_DGRAM, 0);

    if (fd < 0)
        return -1;

    if (bind_loopback(fd, &address) < 0 ||
        check((connect)((SOCKET)fd, (struct sockaddr *)&address,
                      sizeof(address))) < 0 ||
        socket_set_blocking(fd, 0) < 0) {
        int saved = errno;

        socket_close(fd);
        errno = saved;
        return -1;
    }

    fds[0] = fds[1] = fd;
    return 0;
}

void wake_send(const int fds[2]) { (send)((SOCKET)fds[1], "x", 1, 0); }

void wake_clear(const int fds[2]) {
    char ignored[64];

    while ((recv)((SOCKET)fds[0], ignored, sizeof(ignored), 0) > 0)
        ;
}

void wake_close(const int fds[2]) { socket_close(fds[0]); }

// --- files ---

#define WIDE_SIZE 1200

// from go it is utf-8, from the command line it is in the code page of the user
static int to_wide(const char *text, wchar_t *wide) {
    if (MultiByteToWideChar(CP_UTF8, MB_ERR_INVALID_CHARS, text, -1, wide,
                            WIDE_SIZE) > 0 ||
        MultiByteToWideChar(CP_ACP, 0, text, -1, wide, WIDE_SIZE) > 0)
        return 0;

    errno = ENAMETOOLONG;
    return -1;
}

int file_open(const char *path, int flags) {
    wchar_t wide[WIDE_SIZE];

    if (to_wide(path, wide) < 0)
        return -1;
    return _wopen(wide, flags | _O_BINARY | _O_NOINHERIT, _S_IREAD | _S_IWRITE);
}

FILE *file_open_read(const char *path) {
    wchar_t wide[WIDE_SIZE];

    return to_wide(path, wide) < 0 ? NULL : _wfopen(wide, L"rb");
}

ssize_t file_write(int fd, const char *data, size_t length) {
    return _write(fd, data, length > INT_MAX ? INT_MAX : (unsigned)length);
}

int file_sync(int fd) {
    // there is no way for a directory and it is not necessary for ntfs
    return _isatty(fd) ? 0 : _commit(fd);
}

int file_close(int fd) { return _close(fd); }

int file_lock(int fd) {
    OVERLAPPED start = {0};

    return check_file(LockFileEx((HANDLE)_get_osfhandle(fd),
                                 LOCKFILE_EXCLUSIVE_LOCK |
                                     LOCKFILE_FAIL_IMMEDIATELY,
                                 0, 1, 0, &start));
}

int file_delete(const char *path) {
    wchar_t wide[WIDE_SIZE];

    return to_wide(path, wide) < 0 ? -1 : _wunlink(wide);
}

int file_rename(const char *from, const char *to) {
    wchar_t wide_from[WIDE_SIZE];
    wchar_t wide_to[WIDE_SIZE];

    if (to_wide(from, wide_from) < 0 || to_wide(to, wide_to) < 0)
        return -1;
    return check_file(MoveFileExW(wide_from, wide_to,
                                  MOVEFILE_REPLACE_EXISTING |
                                      MOVEFILE_WRITE_THROUGH));
}

int file_link(const char *path, const char *name) {
    wchar_t wide_path[WIDE_SIZE];
    wchar_t wide_name[WIDE_SIZE];

    if (to_wide(path, wide_path) < 0 || to_wide(name, wide_name) < 0)
        return -1;
    return check_file(CreateHardLinkW(wide_name, wide_path, NULL));
}

int directory_create(const char *path) {
    wchar_t wide[WIDE_SIZE];

    if (to_wide(path, wide) < 0)
        return -1;
    return _wmkdir(wide) < 0 && errno != EEXIST ? -1 : 0;
}

// a directory cannot be opened like a file, NUL is a character device and
// file_sync skips these
int directory_open(const char *path) {
    (void)path;
    return _wopen(L"NUL", _O_RDONLY | _O_BINARY | _O_NOINHERIT);
}

struct Listing {
    HANDLE find;
    WIN32_FIND_DATAW found;
    int is_first;
    char name[MAX_PATH * 3 + 1];
};

Listing *listing_open(const char *path) {
    wchar_t wide[WIDE_SIZE + 2];
    Listing *listing;

    if (to_wide(path, wide) < 0)
        return NULL;
    wcscat(wide, L"\\*");

    listing = malloc(sizeof(*listing));
    if (listing == NULL)
        return NULL;

    listing->is_first = 1;
    listing->find = FindFirstFileW(wide, &listing->found);
    if (listing->find == INVALID_HANDLE_VALUE) {
        check_file(FALSE);

        int saved = errno;

        free(listing);
        errno = saved;
        return NULL;
    }

    return listing;
}

const char *listing_next(Listing *listing) {
    if (!listing->is_first && !FindNextFileW(listing->find, &listing->found)) {
        if (GetLastError() == ERROR_NO_MORE_FILES)
            errno = 0;
        else
            check_file(FALSE);
        return NULL;
    }

    listing->is_first = 0;
    if (WideCharToMultiByte(CP_UTF8, 0, listing->found.cFileName, -1,
                            listing->name, sizeof(listing->name), NULL,
                            NULL) == 0)
        listing->name[0] = '\0';
    return listing->name;
}

void listing_close(Listing *listing) {
    FindClose(listing->find);
    free(listing);
}

#endif
