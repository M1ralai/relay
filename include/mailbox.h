#ifndef RELAY_MAILBOX
#define RELAY_MAILBOX

#include <stddef.h>
#include <stdint.h>

#include "config.h"
#include "topic.h"

// workers give published blocks directly to each other, master is not involved.
// every worker has one mailbox. a block is copied only once, the mailboxes of
// all the interested workers point to the same one.
//
// all functions are thread safe.

typedef struct Block {
    // how many workers have not released it yet
    uint32_t users;

    topic_id topic;
    uint32_t slot;
    // of the last line
    uint64_t sequence;
    uint32_t line_count;

    size_t length;
    // it is in the same allocation, after next
    char *data;

    // next block in the mailbox of every worker
    struct Block *next[];
} Block;

// call it before any other function here, while there are no workers
void mailbox_init(const Config *config);

// wake is from event_add_wake, it must stay valid until close
void mailbox_open(uint32_t worker, int wake);

// drops what is inside. nothing arrives after this, until it is opened again.
void mailbox_close(uint32_t worker);

// gives a sequence number to the lines and leaves them to every worker that has
// a subscriber. all workers see all blocks in the same order.
// line_count is the number of lines, see topic_publish.
// worker is the caller, it is not woken up for its own mailbox: it has to call
// mailbox_take before waiting. returns -1 if there is no memory.
int mailbox_publish(uint32_t worker, const char *name, size_t name_length,
                    const char *lines, size_t length, uint32_t line_count);

// is there a worker that is too far behind. publishers should stop then, but it
// is a soft limit and mailbox_publish still works.
int mailbox_is_full(void);

// returns 1 if a mailbox is full, then worker is woken up when there is space
// again. returns 0 if there is already space.
int mailbox_wait_space(uint32_t worker);

// takes everything, NULL if it is empty. they still count for the limit until
// mailbox_done.
Block *mailbox_take(uint32_t worker);

// returns the next one of the taken blocks
Block *mailbox_release(uint32_t worker, Block *block);

// length is the total of the released blocks
void mailbox_done(uint32_t worker, size_t length);

#endif
