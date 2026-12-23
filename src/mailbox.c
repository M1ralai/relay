#include "mailbox.h"
#include "event.h"

#include <pthread.h>
#include <stdlib.h>
#include <string.h>

// publishers are paused while a mailbox has more than this. everything waits
// behind these bytes, other topics too, so a big limit is only latency.
#ifndef MAILBOX_MAX
#define MAILBOX_MAX (32u * 1024)
#endif

typedef struct {
    int is_open;
    int wake;

    Block *first;
    Block *last;

    // taken but not finished blocks are included
    size_t length;

    // wants to know when there is space, see mailbox_wait_space
    int is_waiting;
} Mailbox;

// sequence number and the place in the mailboxes are given together under this
// lock, that is why the order is the same for everybody. topic.c has its own
// lock, it is always taken after this one.
static pthread_mutex_t lock = PTHREAD_MUTEX_INITIALIZER;
static Mailbox boxes[MAX_WORKERS];
static uint32_t worker_count = 0;

// changes only with the lock, but it is also read without it
static uint32_t full_count = 0;

void mailbox_set_workers(uint32_t count) { worker_count = count; }

// functions with _locked must be called while holding the lock

static void change_length_locked(Mailbox *box, size_t length) {
    int was_full = box->length >= MAILBOX_MAX;
    int is_full = length >= MAILBOX_MAX;

    box->length = length;

    if (is_full && !was_full)
        __atomic_store_n(&full_count, full_count + 1, __ATOMIC_RELAXED);

    if (!was_full || is_full)
        return;

    __atomic_store_n(&full_count, full_count - 1, __ATOMIC_RELAXED);

    if (full_count > 0)
        return;

    for (uint32_t i = 0; i < worker_count; i++) {
        if (boxes[i].is_waiting && boxes[i].is_open)
            event_wake(boxes[i].wake);

        boxes[i].is_waiting = 0;
    }
}

void mailbox_open(uint32_t worker, int wake) {
    pthread_mutex_lock(&lock);

    boxes[worker] = (Mailbox){0};
    boxes[worker].is_open = 1;
    boxes[worker].wake = wake;

    pthread_mutex_unlock(&lock);
}

void mailbox_close(uint32_t worker) {
    pthread_mutex_lock(&lock);

    Block *block = boxes[worker].first;

    // before the length, a closed one is not woken up
    boxes[worker].is_open = 0;
    boxes[worker].first = NULL;
    boxes[worker].last = NULL;
    change_length_locked(&boxes[worker], 0);

    pthread_mutex_unlock(&lock);

    while (block != NULL)
        block = mailbox_release(worker, block);
}

int mailbox_publish(uint32_t worker, const char *name, size_t name_length,
                    const char *lines, size_t length, uint32_t line_count) {
    size_t header = sizeof(Block) + worker_count * sizeof(Block *);
    Block *block = malloc(header + length);

    if (block == NULL)
        return -1;

    block->length = length;
    block->data = (char *)block + header;
    memcpy(block->data, lines, length);

    pthread_mutex_lock(&lock);

    Published published =
        topic_publish(name, name_length, lines, length, line_count);
    uint32_t users = 0;

    block->topic = published.id;
    block->slot = published.slot;
    block->sequence = published.sequence;

    for (uint32_t i = 0; i < worker_count; i++) {
        Mailbox *box = &boxes[i];

        // a failed worker is closed before it leaves its topics
        if (!(published.workers >> i & 1) || !box->is_open)
            continue;

        block->next[i] = NULL;
        users++;

        if (box->last != NULL) {
            box->last->next[i] = block;
        } else {
            box->first = block;
            // it takes everything at once, so the first one is enough
            if (i != worker)
                event_wake(box->wake);
        }

        box->last = block;
        change_length_locked(box, box->length + length);
    }

    // nobody can take it before unlock
    block->users = users;

    pthread_mutex_unlock(&lock);

    if (users == 0)
        free(block);

    return 0;
}

int mailbox_is_full(void) {
    return __atomic_load_n(&full_count, __ATOMIC_RELAXED) > 0;
}

int mailbox_wait_space(uint32_t worker) {
    pthread_mutex_lock(&lock);

    int is_full = full_count > 0;

    boxes[worker].is_waiting = is_full;

    pthread_mutex_unlock(&lock);
    return is_full;
}

Block *mailbox_take(uint32_t worker) {
    pthread_mutex_lock(&lock);

    Block *first = boxes[worker].first;

    boxes[worker].first = NULL;
    boxes[worker].last = NULL;

    pthread_mutex_unlock(&lock);
    return first;
}

Block *mailbox_release(uint32_t worker, Block *block) {
    // another worker can free it right after this
    Block *next = block->next[worker];

    if (__atomic_sub_fetch(&block->users, 1, __ATOMIC_ACQ_REL) == 0)
        free(block);

    return next;
}

void mailbox_done(uint32_t worker, size_t length) {
    pthread_mutex_lock(&lock);
    change_length_locked(&boxes[worker], boxes[worker].length - length);
    pthread_mutex_unlock(&lock);
}
