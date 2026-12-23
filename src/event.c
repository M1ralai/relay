#include "event.h"

#include <stddef.h>

#define BATCH_MAX 256

#ifndef _WIN32

void event_close(int loop) { close(loop); }

// closing the fd is enough
void event_forget(int loop, int fd) {
    (void)loop;
    (void)fd;
}

void event_expect_end(int loop, int fd) {
    (void)loop;
    (void)fd;
}

#endif

#ifdef __linux__

#include <stdint.h>
#include <sys/epoll.h>
#include <sys/eventfd.h>

int event_open(void) { return epoll_create1(EPOLL_CLOEXEC); }

int event_change(int loop, int fd, short old_events, short new_events) {
    if (old_events == new_events)
        return 0;

    struct epoll_event event = {0};

    event.data.fd = fd;
    if (new_events & POLLIN)
        event.events |= EPOLLIN;
    if (new_events & POLLOUT)
        event.events |= EPOLLOUT;

    int operation = EPOLL_CTL_MOD;

    if (old_events == 0)
        operation = EPOLL_CTL_ADD;
    else if (new_events == 0)
        operation = EPOLL_CTL_DEL;

    return epoll_ctl(loop, operation, fd, &event);
}

int event_wait(int loop, struct pollfd *results, int max, int timeout_ms) {
    struct epoll_event events[BATCH_MAX];
    int count = epoll_wait(loop, events, max < BATCH_MAX ? max : BATCH_MAX,
                           timeout_ms);

    for (int i = 0; i < count; i++) {
        results[i].fd = events[i].data.fd;
        results[i].events = 0;
        results[i].revents = 0;

        if (events[i].events & EPOLLIN)
            results[i].revents |= POLLIN;
        if (events[i].events & EPOLLOUT)
            results[i].revents |= POLLOUT;
        if (events[i].events & EPOLLERR)
            results[i].revents |= POLLERR;
        if (events[i].events & EPOLLHUP)
            results[i].revents |= POLLHUP;
    }

    return count;
}

// edge triggered: every write is reported once, so nobody has to read it
int event_add_wake(int loop) {
    int wake = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);

    if (wake < 0)
        return -1;

    struct epoll_event event = {0};

    event.data.fd = wake;
    event.events = EPOLLIN | EPOLLET;

    if (epoll_ctl(loop, EPOLL_CTL_ADD, wake, &event) < 0) {
        close(wake);
        return -1;
    }

    return wake;
}

void event_wake(int wake) {
    uint64_t one = 1;
    // fails only if the counter is full, that takes 2^64 wakes
    ssize_t written = write(wake, &one, sizeof(one));

    (void)written;
}

void event_remove_wake(int wake) { close(wake); }

#elif defined(_WIN32)

#include <pthread.h>
#include <stdint.h>
#include <stdlib.h>

// one for each worker and one for the server without workers
#define LOOP_MAX 128
// see event_wait
#define HANGUP_RETRY_MS 10

typedef struct {
    // the first one is for waking up
    WSAPOLLFD *fds;
    char *is_ending;
    uint32_t count;
    uint32_t capacity;
    // results start from here if there are too many
    uint32_t next;

    // place of a descriptor in fds, 0 if it is not there
    uint32_t *index_of;
    size_t index_capacity;

    int wake[2];
    // nobody sends another one until this is seen
    int is_woken;
} Loop;

// a loop is a number like the others, it is the place in this
static Loop *loops[LOOP_MAX];
static pthread_mutex_t loops_lock = PTHREAD_MUTEX_INITIALIZER;

static void free_loop(Loop *loop) {
    free(loop->fds);
    free(loop->is_ending);
    free(loop->index_of);
    free(loop);
}

int event_open(void) {
    Loop *loop = calloc(1, sizeof(*loop));

    if (loop == NULL)
        return -1;

    loop->capacity = 64;
    loop->fds = calloc(loop->capacity, sizeof(*loop->fds));
    loop->is_ending = calloc(loop->capacity, 1);

    if (loop->fds == NULL || loop->is_ending == NULL ||
        wake_open(loop->wake) < 0) {
        free_loop(loop);
        return -1;
    }

    loop->fds[0].fd = (SOCKET)loop->wake[0];
    loop->fds[0].events = POLLIN;
    loop->count = 1;

    int number = -1;

    pthread_mutex_lock(&loops_lock);
    for (int i = 0; i < LOOP_MAX && number < 0; i++) {
        if (loops[i] == NULL) {
            loops[i] = loop;
            number = i;
        }
    }
    pthread_mutex_unlock(&loops_lock);

    if (number < 0) {
        wake_close(loop->wake);
        free_loop(loop);
        errno = EMFILE;
    }

    return number;
}

static Loop *get_loop(int number) {
    pthread_mutex_lock(&loops_lock);
    Loop *loop = loops[number];
    pthread_mutex_unlock(&loops_lock);

    return loop;
}

void event_close(int number) {
    pthread_mutex_lock(&loops_lock);
    Loop *loop = loops[number];
    loops[number] = NULL;
    pthread_mutex_unlock(&loops_lock);

    wake_close(loop->wake);
    free_loop(loop);
}

static int add_fd(Loop *loop, int fd) {
    if ((size_t)fd >= loop->index_capacity) {
        size_t capacity = loop->index_capacity ? loop->index_capacity : 1024;

        while (capacity <= (size_t)fd)
            capacity *= 2;

        uint32_t *grown =
            realloc(loop->index_of, capacity * sizeof(*loop->index_of));

        if (grown == NULL)
            return -1;

        memset(grown + loop->index_capacity, 0,
               (capacity - loop->index_capacity) * sizeof(*grown));
        loop->index_of = grown;
        loop->index_capacity = capacity;
    }

    if (loop->count == loop->capacity) {
        uint32_t capacity = loop->capacity * 2;
        WSAPOLLFD *fds = realloc(loop->fds, capacity * sizeof(*fds));

        if (fds == NULL)
            return -1;
        loop->fds = fds;

        char *is_ending = realloc(loop->is_ending, capacity);

        if (is_ending == NULL)
            return -1;
        loop->is_ending = is_ending;
        loop->capacity = capacity;
    }

    loop->fds[loop->count].fd = (SOCKET)fd;
    loop->fds[loop->count].revents = 0;
    loop->is_ending[loop->count] = 0;
    loop->index_of[fd] = loop->count++;
    return 0;
}

static uint32_t find_fd(const Loop *loop, int fd) {
    return (size_t)fd < loop->index_capacity ? loop->index_of[fd] : 0;
}

void event_forget(int number, int fd) {
    Loop *loop = get_loop(number);
    uint32_t i = find_fd(loop, fd);

    if (i == 0)
        return;

    loop->count--;
    loop->fds[i] = loop->fds[loop->count];
    loop->is_ending[i] = loop->is_ending[loop->count];
    loop->index_of[(size_t)loop->fds[i].fd] = i;
    loop->index_of[fd] = 0;
}

int event_change(int number, int fd, short old_events, short new_events) {
    Loop *loop = get_loop(number);

    (void)old_events;

    if (new_events == 0) {
        event_forget(number, fd);
        return 0;
    }

    if (find_fd(loop, fd) == 0 && add_fd(loop, fd) < 0)
        return -1;

    loop->fds[find_fd(loop, fd)].events = new_events;
    return 0;
}

void event_expect_end(int number, int fd) {
    Loop *loop = get_loop(number);
    uint32_t i = find_fd(loop, fd);

    if (i != 0)
        loop->is_ending[i] = 1;
}

int event_wait(int number, struct pollfd *results, int max, int timeout_ms) {
    Loop *loop = get_loop(number);
    ULONGLONG start = GetTickCount64();

    for (uint32_t i = 1; i < loop->count; i++) {
        if (loop->is_ending[i])
            timeout_ms = 0;
    }

    while (1) {
        int left = -1;

        if (timeout_ms >= 0) {
            ULONGLONG passed = GetTickCount64() - start;

            left = passed < (ULONGLONG)timeout_ms ? timeout_ms - (int)passed : 0;
        }

        if (WSAPoll(loop->fds, loop->count, left) == SOCKET_ERROR) {
            errno = WSAGetLastError() == WSAENOBUFS ? ENOBUFS : EINVAL;
            return -1;
        }

        int is_woken = loop->fds[0].revents != 0;

        if (is_woken) {
            // the caller looks at everything after this, so a wake that comes
            // before the store is not lost
            wake_clear(loop->wake);
            __atomic_store_n(&loop->is_woken, 0, __ATOMIC_SEQ_CST);
        }

        int count = 0;
        int has_hangup = 0;
        uint32_t clients = loop->count - 1;
        uint32_t first = clients > 0 ? loop->next % clients : 0;

        for (uint32_t n = 0; n < clients && count < max; n++) {
            uint32_t i = 1 + (first + n) % clients;
            WSAPOLLFD *fd = &loop->fds[i];
            short revents = (short)(fd->revents & (POLLIN | POLLOUT));

            // like kqueue: end of file and errors are reported as readable or
            // writable, the next recv or send returns the real reason
            if (loop->is_ending[i] || (fd->revents & (POLLERR | POLLNVAL)))
                revents = fd->events;
            else if (fd->revents & POLLHUP) {
                if (fd->events & POLLIN)
                    revents |= POLLIN;
                else if (revents == 0)
                    has_hangup = 1;
            }

            if (revents == 0)
                continue;

            results[count].fd = (int)fd->fd;
            results[count].events = 0;
            results[count].revents = revents;
            count++;
            loop->next = i;
        }

        if (count > 0 || is_woken || left == 0)
            return count;

        // the other side does not send anymore and we do not read now. there is
        // nothing to do, but WSAPoll cannot wait without reporting it.
        if (has_hangup)
            Sleep(HANGUP_RETRY_MS);
    }
}

int event_add_wake(int loop) { return loop; }

void event_wake(int wake) {
    Loop *loop = get_loop(wake);

    if (!__atomic_exchange_n(&loop->is_woken, 1, __ATOMIC_SEQ_CST))
        wake_send(loop->wake);
}

void event_remove_wake(int wake) { (void)wake; }

#else

#include <sys/types.h>

#include <sys/event.h>
#include <sys/time.h>

int event_open(void) { return kqueue(); }

int event_change(int loop, int fd, short old_events, short new_events) {
    struct kevent changes[2];
    int count = 0;
    short changed = (short)(old_events ^ new_events);

    if (changed & POLLIN) {
        EV_SET(&changes[count], (uintptr_t)fd, EVFILT_READ,
               new_events & POLLIN ? EV_ADD : EV_DELETE, 0, 0, NULL);
        count++;
    }

    if (changed & POLLOUT) {
        EV_SET(&changes[count], (uintptr_t)fd, EVFILT_WRITE,
               new_events & POLLOUT ? EV_ADD : EV_DELETE, 0, 0, NULL);
        count++;
    }

    return count > 0 ? kevent(loop, changes, count, NULL, 0, NULL) : 0;
}

int event_wait(int loop, struct pollfd *results, int max, int timeout_ms) {
    struct kevent events[BATCH_MAX];
    struct timespec timeout;

    timeout.tv_sec = timeout_ms / 1000;
    timeout.tv_nsec = (long)(timeout_ms % 1000) * 1000000;

    int count = kevent(loop, NULL, 0, events, max < BATCH_MAX ? max : BATCH_MAX,
                       timeout_ms < 0 ? NULL : &timeout);

    // end of file and errors are reported as readable or writable, the next
    // recv or send returns the real reason.
    for (int i = 0; i < count; i++) {
        results[i].fd = (int)events[i].ident;
        results[i].events = 0;
        results[i].revents =
            events[i].filter == EVFILT_READ ? POLLIN : POLLOUT;
    }

    return count;
}

// there is no descriptor for this, loop is enough. its own number is the
// identity of the event because it can never be one of the watched ones.
int event_add_wake(int loop) {
    struct kevent change;

    EV_SET(&change, (uintptr_t)loop, EVFILT_USER, EV_ADD | EV_CLEAR, 0, 0,
           NULL);

    return kevent(loop, &change, 1, NULL, 0, NULL) < 0 ? -1 : loop;
}

void event_wake(int wake) {
    struct kevent change;

    EV_SET(&change, (uintptr_t)wake, EVFILT_USER, 0, NOTE_TRIGGER, 0, NULL);
    kevent(wake, &change, 1, NULL, 0, NULL);
}

// closing the loop is enough
void event_remove_wake(int wake) { (void)wake; }

#endif
