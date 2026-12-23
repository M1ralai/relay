#include "event.h"

#include <stddef.h>
#include <unistd.h>

#define BATCH_MAX 256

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
