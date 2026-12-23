#include "log.h"

#include "platform.h"

#include <errno.h>
#include <pthread.h>
#include <stdarg.h>
#include <stdio.h>
#include <string.h>
#ifdef _WIN32
#include <io.h>
#endif

// when poll says that a pipe is writable, it has space for at least this much.
// it is the smallest PIPE_BUF that posix allows.
#define LOG_LINE_MAX 512

// also keeps the lines of different threads apart, it is never held for long
static pthread_mutex_t lock = PTHREAD_MUTEX_INITIALIZER;
static unsigned long dropped = 0;

// returns -1 if it would block
static int write_locked(const char *line, size_t length) {
#ifdef _WIN32
    // there is no way to ask, so here a full pipe stops us
    return _write(2, line, (unsigned)length) < 0 ? -1 : 0;
#else
    struct pollfd out = {.fd = STDERR_FILENO, .events = POLLOUT};

    if (poll(&out, 1, 0) <= 0 || !(out.revents & POLLOUT))
        return -1;

    return write(STDERR_FILENO, line, length) < 0 ? -1 : 0;
#endif
}

// length is what snprintf returned, it can be more than what fits
static void finish_locked(char *line, int length) {
    if (length < 0)
        return;
    if (length > LOG_LINE_MAX - 2)
        length = LOG_LINE_MAX - 2;

    line[length] = '\n';

    if (dropped > 0) {
        char notice[64];
        int size = snprintf(notice, sizeof(notice), "%lu log lines dropped\n",
                            dropped);

        if (write_locked(notice, (size_t)size) == 0)
            dropped = 0;
    }

    if (write_locked(line, (size_t)length + 1) < 0)
        dropped++;
}

void log_line(const char *format, ...) {
    int saved = errno;
    char line[LOG_LINE_MAX];
    va_list arguments;

    pthread_mutex_lock(&lock);

    va_start(arguments, format);
    finish_locked(line, vsnprintf(line, sizeof(line), format, arguments));
    va_end(arguments);

    pthread_mutex_unlock(&lock);
    errno = saved;
}

void log_errno(const char *what) {
    int saved = errno;
    char line[LOG_LINE_MAX];

    // strerror can use the same buffer for every thread
    pthread_mutex_lock(&lock);
    finish_locked(line,
                  snprintf(line, sizeof(line), "%s: %s", what, strerror(saved)));
    pthread_mutex_unlock(&lock);

    errno = saved;
}
