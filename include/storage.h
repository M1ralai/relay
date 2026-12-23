#ifndef RELAY_STORAGE
#define RELAY_STORAGE

#include <stddef.h>
#include <stdint.h>

#include "config.h"

// keeps the history of topics on disk. publishing never waits for the disk:
// lines go to a buffer and one thread writes them.
//
// files in the directory, N is a number that only grows:
//   log-N        published lines after snapshot N
//   snapshot-N   whole history at the moment when log-N was started
//   clean        only after a normal exit, see TopicState
//   lock         only one server can use the directory
// when the log gets big a new snapshot is taken and the older files are
// deleted, so disk usage depends on the size of the history.
//
// what can be lost:
//   server crashes    what was published in the last few milliseconds
//   power is lost     about the last second
//   disk is too slow or full    memory and disk differ until the next snapshot

// loads everything into topics and starts the thread. call it after
// topic_init, while nobody else uses topics. returns -1 on error, a
// directory that cannot be read completely is an error too.
int storage_open(const Config *config);

// writes what is waiting and stops the thread. does nothing if it is not open.
// if somebody still publishes then they wait forever in storage_append, so a
// message is never accepted without being saved. exit after this.
void storage_close(void);

// called by topic_publish while it holds the topic lock, so the order on disk
// is the order of publishing. last is the sequence number of the last line.
// does nothing if storage is not open.
void storage_append(uint64_t last, uint32_t line_count, const char *lines,
                    size_t length);

// called by topic_start_snapshot, also with the topic lock. what is appended
// after this goes to the next log.
void storage_rotate(void);

#endif
