#include "topic.h"

#include <pthread.h>
#include <stdlib.h>
#include <string.h>

#define FIRST_BUCKET_COUNT 1024

typedef struct HistoryLine {
    struct HistoryLine *next;
    uint64_t sequence;
    size_t length;
    char data[];
} HistoryLine;

struct Topic {
    Topic *next;
    topic_id id;
    uint32_t slot;
    uint32_t hash;
    uint32_t users;

    uint64_t workers;
    uint32_t subscribers[MAX_WORKERS];

    // only for filters with wildcards
    int is_wildcard;
    Topic *next_wildcard;
    Topic *previous_wildcard;

    // workers of all the wildcards matching this topic. valid only while
    // generation is the same with wildcard_generation.
    uint64_t wildcard_workers;
    uint64_t generation;

    // oldest line first
    HistoryLine *first_line;
    HistoryLine *last_line;
    uint32_t line_count;

    // only for topics without users
    int is_idle;
    Topic *idle_prev;
    Topic *idle_next;

    size_t length;
    char name[];
};

static pthread_mutex_t lock = PTHREAD_MUTEX_INITIALIZER;
static Topic **buckets;
static size_t bucket_count = 0;
static size_t topic_count = 0;
static topic_id last_id = 0;

// slots of the deleted topics. it always has space for all of them, so giving
// a slot back cannot fail.
static uint32_t *free_slots;
static uint32_t free_slot_count = 0;
static uint32_t slot_count = 0;
static uint32_t slot_capacity = 0;

static Topic *wildcards;
// changes when the workers of any wildcard change
static uint64_t wildcard_generation = 1;

static uint32_t history_max = 0;
static uint64_t last_sequence = 0;

// topics without users, the one that is unused for the longest time first
static Topic *idle_first;
static Topic *idle_last;
static uint32_t idle_count = 0;

void topic_set_history(uint32_t count) { history_max = count; }

// fnv-1a
uint32_t topic_hash(const char *name, size_t length) {
    uint32_t hash = 2166136261u;

    for (size_t i = 0; i < length; i++) {
        hash ^= (unsigned char)name[i];
        hash *= 16777619u;
    }

    return hash;
}

// functions with _locked must be called while holding the lock

// keeps the lists short, a list is searched for every publish
static int grow_buckets_locked(void) {
    if (topic_count < bucket_count)
        return 0;

    size_t count = bucket_count ? bucket_count * 2 : FIRST_BUCKET_COUNT;
    Topic **grown = calloc(count, sizeof(Topic *));

    // old one still works, it is only slower
    if (grown == NULL)
        return bucket_count ? 0 : -1;

    for (size_t i = 0; i < bucket_count; i++) {
        while (buckets[i] != NULL) {
            Topic *topic = buckets[i];

            buckets[i] = topic->next;
            topic->next = grown[topic->hash % count];
            grown[topic->hash % count] = topic;
        }
    }

    free(buckets);
    buckets = grown;
    bucket_count = count;
    return 0;
}

static int take_slot_locked(uint32_t *slot) {
    if (free_slot_count > 0) {
        *slot = free_slots[--free_slot_count];
        return 0;
    }

    if (slot_count == slot_capacity) {
        uint32_t capacity = slot_capacity ? slot_capacity * 2 : 1024;
        uint32_t *slots = realloc(free_slots, capacity * sizeof(*slots));

        if (slots == NULL)
            return -1;

        free_slots = slots;
        slot_capacity = capacity;
    }

    *slot = slot_count++;
    return 0;
}

static void remove_idle_locked(Topic *topic) {
    if (!topic->is_idle)
        return;

    if (topic->idle_prev != NULL)
        topic->idle_prev->idle_next = topic->idle_next;
    else
        idle_first = topic->idle_next;

    if (topic->idle_next != NULL)
        topic->idle_next->idle_prev = topic->idle_prev;
    else
        idle_last = topic->idle_prev;

    topic->is_idle = 0;
    topic->idle_prev = NULL;
    topic->idle_next = NULL;
    idle_count--;
}

static void remove_first_line_locked(Topic *topic) {
    HistoryLine *line = topic->first_line;

    topic->first_line = line->next;
    if (topic->first_line == NULL)
        topic->last_line = NULL;

    topic->line_count--;
    free(line);
}

static void delete_locked(Topic *topic) {
    remove_idle_locked(topic);

    while (topic->first_line != NULL)
        remove_first_line_locked(topic);

    Topic **link = &buckets[topic->hash % bucket_count];

    while (*link != topic)
        link = &(*link)->next;

    *link = topic->next;

    // nobody is subscribed at this point, so generation can stay the same
    if (topic->is_wildcard) {
        // no searching here, a client can leave thousands of them at once
        if (topic->previous_wildcard != NULL)
            topic->previous_wildcard->next_wildcard = topic->next_wildcard;
        else
            wildcards = topic->next_wildcard;

        if (topic->next_wildcard != NULL)
            topic->next_wildcard->previous_wildcard = topic->previous_wildcard;
    }

    free_slots[free_slot_count++] = topic->slot;
    topic_count--;
    free(topic);
}

// deletes a topic without users, or keeps it for a while if it has history
static void release_locked(Topic *topic) {
    if (topic->users > 0)
        return;

    if (topic->first_line == NULL) {
        delete_locked(topic);
        return;
    }

    remove_idle_locked(topic);

    topic->is_idle = 1;
    topic->idle_prev = idle_last;
    if (idle_last != NULL)
        idle_last->idle_next = topic;
    else
        idle_first = topic;
    idle_last = topic;
    idle_count++;

    if (idle_count > HISTORY_TOPICS_MAX)
        delete_locked(idle_first);
}

static Topic *find_or_create_locked(const char *name, size_t length) {
    uint32_t hash = topic_hash(name, length);

    if (grow_buckets_locked() < 0)
        return NULL;

    Topic **bucket = &buckets[hash % bucket_count];

    for (Topic *topic = *bucket; topic != NULL; topic = topic->next) {
        if (topic->hash == hash && topic_has_name(topic, name, length))
            return topic;
    }

    if (last_id == UINT32_MAX)
        return NULL;

    Topic *topic = calloc(1, sizeof(*topic) + length);

    if (topic == NULL || take_slot_locked(&topic->slot) < 0) {
        free(topic);
        return NULL;
    }

    topic->id = ++last_id;
    topic->hash = hash;
    topic->length = length;
    memcpy(topic->name, name, length);

    topic->next = *bucket;
    *bucket = topic;
    topic_count++;

    topic->is_wildcard = memchr(name, '+', length) != NULL ||
                         memchr(name, '#', length) != NULL;

    if (topic->is_wildcard) {
        topic->next_wildcard = wildcards;
        if (wildcards != NULL)
            wildcards->previous_wildcard = topic;
        wildcards = topic;
    }

    return topic;
}

Topic *topic_open(const char *name, size_t length) {
    pthread_mutex_lock(&lock);

    Topic *topic = find_or_create_locked(name, length);

    if (topic != NULL) {
        remove_idle_locked(topic);
        topic->users++;
    }

    pthread_mutex_unlock(&lock);
    return topic;
}

void topic_close(Topic *topic) {
    pthread_mutex_lock(&lock);

    topic->users--;
    release_locked(topic);

    pthread_mutex_unlock(&lock);
}

// these do not change after open, no need for the lock
topic_id topic_get_id(const Topic *topic) { return topic->id; }

uint32_t topic_get_slot(const Topic *topic) { return topic->slot; }

int topic_has_name(const Topic *topic, const char *name, size_t length) {
    return topic->length == length && !memcmp(topic->name, name, length);
}

int topic_is_wildcard(const Topic *topic) { return topic->is_wildcard; }

// goes level by level, name never has a wildcard in it
int topic_matches(const Topic *filter, const char *name, size_t length) {
    const char *pattern = filter->name;
    size_t i = 0;
    size_t j = 0;

    while (i < filter->length) {
        if (pattern[i] == '#')
            return 1;

        if (pattern[i] == '+') {
            i++;
            while (j < length && name[j] != '/')
                j++;
        } else {
            while (i < filter->length && pattern[i] != '/') {
                if (j == length || name[j] != pattern[i])
                    return 0;
                i++;
                j++;
            }
        }

        if (i == filter->length)
            return j == length;

        // pattern has another level. if name does not, only "/#" can match
        if (j == length)
            return filter->length - i == 2 && pattern[i + 1] == '#';
        if (name[j] != '/')
            return 0;

        i++;
        j++;
    }

    // pattern ends with '/', so the last level of name must be empty too
    return j == length;
}

static int compare_lines(const void *a, const void *b) {
    const HistoryLine *left = *(HistoryLine *const *)a;
    const HistoryLine *right = *(HistoryLine *const *)b;

    return (left->sequence > right->sequence) -
           (left->sequence < right->sequence);
}

// adds the lines of every topic that filter matches, lines can be NULL to only
// count them
static size_t collect_lines_locked(const Topic *filter, HistoryLine **lines) {
    size_t count = 0;

    for (size_t i = 0; i < bucket_count; i++) {
        for (Topic *topic = buckets[i]; topic != NULL; topic = topic->next) {
            if (topic->first_line == NULL ||
                !topic_matches(filter, topic->name, topic->length))
                continue;

            for (HistoryLine *line = topic->first_line; line != NULL;
                 line = line->next) {
                if (lines != NULL)
                    lines[count] = line;
                count++;
            }
        }
    }

    return count;
}

static char *copy_history_locked(const Topic *topic, size_t max_length,
                                 size_t *length) {
    size_t count = topic->line_count;

    *length = 0;

    if (topic->is_wildcard)
        count = collect_lines_locked(topic, NULL);
    if (count == 0)
        return NULL;

    HistoryLine **lines = malloc(count * sizeof(HistoryLine *));

    if (lines == NULL)
        return NULL;

    if (topic->is_wildcard) {
        // lines of different topics are mixed in the order of publishing
        collect_lines_locked(topic, lines);
        qsort(lines, count, sizeof(HistoryLine *), compare_lines);
    } else {
        size_t i = 0;

        for (HistoryLine *line = topic->first_line; line != NULL;
             line = line->next)
            lines[i++] = line;
    }

    size_t start = count;

    while (start > 0 && *length + lines[start - 1]->length <= max_length)
        *length += lines[--start]->length;

    char *history = *length > 0 ? malloc(*length) : NULL;

    if (history != NULL) {
        size_t offset = 0;

        for (size_t i = start; i < count; i++) {
            memcpy(history + offset, lines[i]->data, lines[i]->length);
            offset += lines[i]->length;
        }
    } else {
        *length = 0;
    }

    free(lines);
    return history;
}

uint64_t topic_subscribe(Topic *topic, uint32_t worker, size_t max_length,
                         char **history, size_t *length) {
    *history = NULL;
    *length = 0;

    // history and the sequence number are taken together with subscribing. so
    // a message is either in history or comes later, never both or none.
    pthread_mutex_lock(&lock);

    if (topic->subscribers[worker]++ == 0) {
        topic->workers |= (uint64_t)1 << worker;

        if (topic->is_wildcard)
            wildcard_generation++;
    }

    if (history_max > 0)
        *history = copy_history_locked(topic, max_length, length);

    uint64_t sequence = last_sequence;

    pthread_mutex_unlock(&lock);
    return sequence;
}

void topic_unsubscribe(Topic *topic, uint32_t worker) {
    pthread_mutex_lock(&lock);

    if (--topic->subscribers[worker] == 0) {
        topic->workers &= ~((uint64_t)1 << worker);

        if (topic->is_wildcard)
            wildcard_generation++;
    }

    pthread_mutex_unlock(&lock);
}

static uint64_t workers_locked(Topic *topic) {
    // matching every wildcard for every publish is slow, remember the result
    if (topic->generation != wildcard_generation) {
        topic->wildcard_workers = 0;

        for (Topic *w = wildcards; w != NULL; w = w->next_wildcard) {
            if (topic_matches(w, topic->name, topic->length))
                topic->wildcard_workers |= w->workers;
        }

        topic->generation = wildcard_generation;
    }

    return topic->workers | topic->wildcard_workers;
}

int topic_is_wanted(Topic *topic) {
    if (history_max > 0)
        return 1;

    pthread_mutex_lock(&lock);
    uint64_t workers = workers_locked(topic);
    pthread_mutex_unlock(&lock);

    return workers != 0;
}

static void save_line_locked(Topic *topic, const char *data, size_t length) {
    HistoryLine *line = malloc(sizeof(*line) + length);

    // live subscribers still get it, only history misses this line
    if (line == NULL)
        return;

    line->next = NULL;
    line->sequence = last_sequence;
    line->length = length;
    memcpy(line->data, data, length);

    if (topic->last_line != NULL)
        topic->last_line->next = line;
    else
        topic->first_line = line;
    topic->last_line = line;
    topic->line_count++;

    if (topic->line_count > history_max)
        remove_first_line_locked(topic);
}

Published topic_publish(const char *name, size_t name_length, const char *lines,
                        size_t length, uint32_t line_count) {
    Published published = {0};

    pthread_mutex_lock(&lock);

    // publisher can leave before its message arrives here
    Topic *topic = find_or_create_locked(name, name_length);

    if (topic != NULL) {
        // without history nobody needs the lines one by one
        size_t start = history_max > 0 ? 0 : length;

        if (history_max == 0)
            last_sequence += line_count;

        while (start < length) {
            const char *end = memchr(lines + start, '\n', length - start);
            size_t line_length = (size_t)(end - (lines + start)) + 1;

            last_sequence++;
            save_line_locked(topic, lines + start, line_length);

            start += line_length;
        }

        published.id = topic->id;
        published.slot = topic->slot;
        published.sequence = last_sequence;
        published.workers = workers_locked(topic);

        release_locked(topic);
    }

    pthread_mutex_unlock(&lock);
    return published;
}
