#ifndef RELAY_EVENT
#define RELAY_EVENT

#include "platform.h"

// kqueue on macos and bsd, epoll on linux. unlike poll, waiting costs only as
// much as the number of ready descriptors, not all of them. windows has nothing
// like these for sockets, there it is WSAPoll and it looks at all of them.
// events are the same with poll: POLLIN, POLLOUT and for results also POLLERR,
// POLLHUP. they are level triggered, just like poll.

// returns a descriptor for the functions below, or -1
int event_open(void);
void event_close(int loop);

// old_events is what was given last time for this fd, 0 for a new one.
int event_change(int loop, int fd, short old_events, short new_events);

// call it just before closing the fd
void event_forget(int loop, int fd);

// call it after shutdown of our own socket, event_wait must report the fd then.
// only windows needs help for it.
void event_expect_end(int loop, int fd);

// fills fd and revents. the same fd can come twice, once for each direction.
// returns the number of results, 0 on timeout, -1 on error.
int event_wait(int loop, struct pollfd *results, int max, int timeout_ms);

// another thread can interrupt event_wait with event_wake. a wake is remembered
// if nobody is waiting, and many of them can become one. it is reported as a
// ready descriptor that is not one of the watched ones, just ignore it. or
// event_wait returns 0.
// returns what event_wake needs, or -1. remove it before closing the loop.
int event_add_wake(int loop);
void event_wake(int wake);
void event_remove_wake(int wake);

#endif
