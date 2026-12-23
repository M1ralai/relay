#ifndef RELAY_LOG
#define RELAY_LOG

// one line to stderr, '\n' is added here. never blocks: if nobody reads the
// other end of stderr then lines are dropped, and counted for the next one that
// can be written. a full pipe must not stop the event loop.
// errno stays the same.
void log_line(const char *format, ...);

// perror, but with log_line
void log_errno(const char *what);

#endif
