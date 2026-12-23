#ifndef RELAY_PLATFORM
#define RELAY_PLATFORM

// everything that is different on windows. the rest of the code is written for
// posix: sockets have the same names, return values and errno everywhere, and
// what windows does not have at all is a function here.

#include <errno.h>
#include <stddef.h>
#include <stdio.h>
#include <string.h>
#include <sys/types.h>

#ifdef _WIN32

#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#ifndef NOMINMAX
#define NOMINMAX
#endif

// ours has an int, like posix. windows promises that a handle fits in it.
#define pollfd winsock_pollfd
#include <winsock2.h>
#include <ws2tcpip.h>
#undef pollfd
#include <windows.h>

struct pollfd {
    int fd;
    short events;
    short revents;
};
typedef unsigned long nfds_t;

#define SHUT_RD SD_RECEIVE
#define SHUT_WR SD_SEND
#define SHUT_RDWR SD_BOTH

int windows_socket(int family, int type, int protocol);
int windows_accept(int fd, struct sockaddr *address, socklen_t *length);
int windows_connect(int fd, const struct sockaddr *address, socklen_t length);
int windows_bind(int fd, const struct sockaddr *address, socklen_t length);
int windows_listen(int fd, int backlog);
int windows_shutdown(int fd, int how);
int windows_setsockopt(int fd, int level, int name, const void *value,
                       socklen_t length);
int windows_getsockopt(int fd, int level, int name, void *value,
                       socklen_t *length);
ssize_t windows_recv(int fd, void *data, size_t length, int flags);
ssize_t windows_send(int fd, const void *data, size_t length, int flags);
int windows_poll(struct pollfd *fds, nfds_t count, int timeout_ms);
// the one of windows does not know the errors of sockets
const char *windows_strerror(int error);

#define socket(...) windows_socket(__VA_ARGS__)
#define accept(...) windows_accept(__VA_ARGS__)
#define connect(...) windows_connect(__VA_ARGS__)
#define bind(...) windows_bind(__VA_ARGS__)
#define listen(...) windows_listen(__VA_ARGS__)
#define shutdown(...) windows_shutdown(__VA_ARGS__)
#define setsockopt(...) windows_setsockopt(__VA_ARGS__)
#define getsockopt(...) windows_getsockopt(__VA_ARGS__)
#define recv(...) windows_recv(__VA_ARGS__)
#define send(...) windows_send(__VA_ARGS__)
#define poll(...) windows_poll(__VA_ARGS__)
#define strerror(...) windows_strerror(__VA_ARGS__)

#else

#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#endif

// --- sockets ---

int socket_close(int fd);
int socket_set_blocking(int fd, int blocking);
// child processes do not get it
int socket_keep_private(int fd);
// two connected stream sockets
int socket_pair(int pair[2]);

// for interrupting a poll from another thread. poll fds[0] for POLLIN, then
// clear it. many wakes can become one, none of these block.
int wake_open(int fds[2]);
void wake_send(const int fds[2]);
void wake_clear(const int fds[2]);
void wake_close(const int fds[2]);

// --- files ---

// paths are utf-8 on windows. only the user can read a new file. flags are
// O_WRONLY, O_CREAT...
int file_open(const char *path, int flags);
FILE *file_open_read(const char *path);
ssize_t file_write(int fd, const char *data, size_t length);
// returns after the disk really has it
int file_sync(int fd);
int file_close(int fd);
// fails if another process has the lock, it is released with the file
int file_lock(int fd);
int file_delete(const char *path);
// atomic, to can already exist
int file_rename(const char *from, const char *to);
// the same file with a second name
int file_link(const char *path, const char *name);

// it is fine if it already exists
int directory_create(const char *path);
// a descriptor for file_sync and file_close, new names are safe after a sync
int directory_open(const char *path);

typedef struct Listing Listing;

Listing *listing_open(const char *path);
// NULL at the end with errno 0, or on error. valid until the next call.
const char *listing_next(Listing *listing);
void listing_close(Listing *listing);

#endif
