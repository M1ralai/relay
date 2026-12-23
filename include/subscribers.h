#ifndef RELAY_SUBSCRIBERS
#define RELAY_SUBSCRIBERS

#include "topic.h"

// a matrix of topics and descriptors, but a row has only the descriptors that
// are subscribed. rows are indexed with topic_get_slot and grow when needed, so
// there is no limit for topics and publishing costs as much as the number of
// subscribers. every worker has its own table, there is no locking.

typedef struct {
    int fd;
    // which topic of that client this is, see ClientTopic
    uint32_t topic_index;
} Subscriber;

typedef struct {
    uint32_t *slots;
    uint32_t count;
    uint32_t capacity;
    uint64_t generation;
} SlotList;

typedef struct {
    // slots are reused, this tells which topic the row is really for
    topic_id id;

    Subscriber *subscribers;
    uint32_t count;
    uint32_t capacity;

    // only for wildcards with subscribers
    const Topic *filter;
    uint32_t wildcard_position;

    // slots of the wildcards that match this topic, remembered until the
    // wildcards of the table change
    SlotList matches;
} SubscriberRow;

typedef struct {
    SubscriberRow *rows;
    uint32_t row_count;

    // slots of the wildcards that have a subscriber here
    SlotList wildcards;

    // for a late message whose slot is already used by another topic
    SlotList late_matches;
} SubscriberTable;

// position is needed to remove it later. nothing changes if it returns -1.
int subscribers_add(SubscriberTable *table, const Topic *topic,
                    Subscriber subscriber, uint32_t *position);

// the last subscriber of the row moves to the empty position. returns 1 and
// writes it to moved if there was one.
int subscribers_remove(SubscriberTable *table, uint32_t slot, uint32_t position,
                       Subscriber *moved);

// NULL if nobody is subscribed exactly to this topic
SubscriberRow *subscribers_get(SubscriberTable *table, uint32_t slot,
                               topic_id id);

// wildcards matching the topic, their rows are table->rows[slots[i]]. valid
// until the next call. returns NULL if there is no memory.
const SlotList *subscribers_match(SubscriberTable *table, uint32_t slot,
                                  topic_id id, const char *name, size_t length);

void subscribers_free(SubscriberTable *table);

#endif
