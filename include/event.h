#ifndef RELAY_EVENT
#define RELAY_EVENT

#include <poll.h>

// kqueue on macos and bsd, epoll on linux. unlike poll, waiting costs only as
// much as the number of ready descriptors, not all of them.
// events are the same with poll: POLLIN, POLLOUT and for results also POLLERR,
// POLLHUP. they are level triggered, just like poll.

// returns a descriptor for the functions below, or -1
int event_open(void);

// old_events is what was given last time for this fd, 0 for a new one. closing
// the fd removes it, there is no need to call this before close.
int event_change(int loop, int fd, short old_events, short new_events);

// fills fd and revents. the same fd can come twice, once for each direction.
// returns the number of results, 0 on timeout, -1 on error.
int event_wait(int loop, struct pollfd *results, int max, int timeout_ms);

#endif
