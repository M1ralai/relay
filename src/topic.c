#ifndef _DEFAULT_SOURCE
#define _DEFAULT_SOURCE
#endif

#include "topic.h"
#include "storage.h"

#include <pthread.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#define FIRST_BUCKET_COUNT 1024

// more than what can be published after the last write to the disk
#define SEQUENCE_JUMP ((uint64_t)1 << 32)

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
    // last message of this topic that is not in history anymore
    uint64_t dropped;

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
static uint32_t idle_max = 0;
static uint64_t last_sequence = 0;
// only while loading
static uint64_t last_loaded = 0;

// messages up to this can be missing without anybody knowing their topic: the
// topic is deleted, or they are from before this server. changes only with the
// lock, but it is also read without it.
static uint64_t forgotten = 0;

// topics without users, the one that is unused for the longest time first
static Topic *idle_first;
static Topic *idle_last;
static uint32_t idle_count = 0;

void topic_init(const Config *config) {
    history_max = config->history;
    idle_max = config->idle_topics;

    // without saved history the clock keeps the numbers growing. nobody can
    // publish a message in every nanosecond, so it cannot pass the next start.
    struct timespec time;

    clock_gettime(CLOCK_REALTIME, &time);
    last_sequence =
        (uint64_t)time.tv_sec * 1000000000 + (uint64_t)time.tv_nsec;
    forgotten = last_sequence;
}

static void forget_locked(uint64_t sequence) {
    if (sequence > forgotten)
        __atomic_store_n(&forgotten, sequence, __ATOMIC_RELAXED);
}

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

    topic->dropped = line->sequence;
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
    forget_locked(topic->dropped);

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

    if (idle_count > idle_max)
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

typedef struct {
    HistoryLine **lines;
    size_t count;
    // last message that is missing
    uint64_t dropped;
} Collected;

static void collect_topic_locked(const Topic *topic, uint64_t after,
                                 Collected *collected) {
    if (topic->dropped > collected->dropped)
        collected->dropped = topic->dropped;

    for (HistoryLine *line = topic->first_line; line != NULL;
         line = line->next) {
        if (line->sequence <= after)
            continue;
        if (collected->lines != NULL)
            collected->lines[collected->count] = line;
        collected->count++;
    }
}

// topic, or everything it matches if it is a wildcard. lines can be NULL to
// only count them.
static void collect_lines_locked(const Topic *topic, uint64_t after,
                                 Collected *collected) {
    collected->count = 0;
    collected->dropped = 0;

    if (!topic->is_wildcard) {
        collect_topic_locked(topic, after, collected);
        return;
    }

    for (size_t i = 0; i < bucket_count; i++) {
        for (Topic *t = buckets[i]; t != NULL; t = t->next) {
            if ((t->first_line != NULL || t->dropped > 0) &&
                topic_matches(topic, t->name, t->length))
                collect_topic_locked(t, after, collected);
        }
    }
}

static size_t count_digits(uint64_t number) {
    size_t digits = 1;

    while (number >= 10) {
        number /= 10;
        digits++;
    }

    return digits;
}

size_t topic_number_lines(char *out, uint64_t first, const char *lines,
                          size_t length) {
    char number[SEQUENCE_DIGITS];
    size_t digits = count_digits(first);
    size_t offset = 0;
    size_t start = 0;

    for (size_t i = digits; i > 0; i--) {
        number[i - 1] = (char)('0' + first % 10);
        first /= 10;
    }

    while (start < length) {
        const char *end = memchr(lines + start, '\n', length - start);
        size_t line_length = (size_t)(end - (lines + start)) + 1;

        memcpy(out + offset, "MSG ", 4);
        memcpy(out + offset + 4, number, digits);
        out[offset + 4 + digits] = ' ';
        memcpy(out + offset + 5 + digits, lines + start + 4, line_length - 4);
        offset += line_length + digits + 1;
        start += line_length;

        // most of the time only the last digit changes
        size_t i = digits;

        while (i > 0 && number[i - 1] == '9')
            number[--i] = '0';

        if (i > 0) {
            number[i - 1]++;
        } else if (digits < SEQUENCE_DIGITS) {
            memmove(number + 1, number, digits);
            number[0] = '1';
            digits++;
        }
    }

    return offset;
}

static void copy_history_locked(const Topic *topic, HistoryRequest request,
                                Joined *joined) {
    Collected collected = {0};

    // not from this server, or its clock went back. everything is new then
    int is_unknown = request.after > last_sequence;

    if (is_unknown)
        request.after = 0;

    collect_lines_locked(topic, request.after, &collected);

    joined->has_gap =
        is_unknown || (request.after > 0 && (collected.dropped > request.after ||
                                             forgotten > request.after));

    size_t count = collected.count;

    if (count == 0)
        return;

    HistoryLine **lines = malloc(count * sizeof(HistoryLine *));

    if (lines == NULL) {
        joined->has_gap = 1;
        return;
    }

    collected.lines = lines;
    collect_lines_locked(topic, request.after, &collected);

    // lines of different topics are mixed in the order of publishing
    if (topic->is_wildcard)
        qsort(lines, count, sizeof(HistoryLine *), compare_lines);

    size_t start = count;
    size_t length = 0;

    while (start > 0) {
        const HistoryLine *line = lines[start - 1];
        size_t size = line->length;

        if (request.is_numbered)
            size += count_digits(line->sequence) + 1;
        if (length + size > request.max_length)
            break;

        length += size;
        start--;
    }

    char *history = length > 0 ? malloc(length) : NULL;

    if (start > 0 || history == NULL)
        joined->has_gap = 1;

    if (history != NULL) {
        size_t offset = 0;

        for (size_t i = start; i < count; i++) {
            if (request.is_numbered) {
                offset += topic_number_lines(history + offset,
                                             lines[i]->sequence, lines[i]->data,
                                             lines[i]->length);
            } else {
                memcpy(history + offset, lines[i]->data, lines[i]->length);
                offset += lines[i]->length;
            }
        }

        joined->history = history;
        joined->length = length;
    }

    free(lines);
}

Joined topic_subscribe(Topic *topic, uint32_t worker, HistoryRequest request) {
    Joined joined = {0};

    // history and the sequence number are taken together with subscribing. so
    // a message is either in history or comes later, never both or none.
    pthread_mutex_lock(&lock);

    if (topic->subscribers[worker]++ == 0) {
        topic->workers |= (uint64_t)1 << worker;

        if (topic->is_wildcard)
            wildcard_generation++;
    }

    if (history_max > 0)
        copy_history_locked(topic, request, &joined);
    else
        // messages without a subscriber do not even get a number
        joined.has_gap = request.after > 0;

    joined.sequence = last_sequence;

    pthread_mutex_unlock(&lock);
    return joined;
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

static int save_line_locked(Topic *topic, uint64_t sequence, const char *data,
                            size_t length) {
    HistoryLine *line = malloc(sizeof(*line) + length);

    if (line == NULL)
        return -1;

    line->next = NULL;
    line->sequence = sequence;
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
    return 0;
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

            // without memory live subscribers still get it, only history
            // misses this line
            last_sequence++;
            if (save_line_locked(topic, last_sequence, lines + start,
                                 line_length) < 0)
                topic->dropped = last_sequence;

            start += line_length;
        }

        if (history_max > 0)
            storage_append(last_sequence, line_count, lines, length);

        published.id = topic->id;
        published.slot = topic->slot;
        published.sequence = last_sequence;
        published.workers = workers_locked(topic);

        release_locked(topic);
    }

    pthread_mutex_unlock(&lock);
    return published;
}

int topic_load(uint64_t sequence, const char *line, size_t length) {
    if (length < 7 || memcmp(line, "MSG ", 4) != 0 || line[length - 1] != '\n')
        return 1;

    const char *name = line + 4;
    const char *space = memchr(name, ' ', length - 4);

    if (space == NULL || space == name || space - name > TOPIC_NAME_MAX)
        return 1;

    size_t name_length = (size_t)(space - name);

    if (memchr(name, '+', name_length) != NULL ||
        memchr(name, '#', name_length) != NULL)
        return 1;

    int err = 0;

    pthread_mutex_lock(&lock);

    // topics are not released until the end. files do not tell which one is
    // unused for the longest time before all of them are read.
    Topic *topic = find_or_create_locked(name, name_length);

    if (topic == NULL)
        err = -1;
    else if (topic->last_line == NULL || topic->last_line->sequence < sequence)
        err = save_line_locked(topic, sequence, line, length);

    if (sequence > last_loaded)
        last_loaded = sequence;

    pthread_mutex_unlock(&lock);
    return err;
}

static int compare_last_lines(const void *a, const void *b) {
    const Topic *left = *(Topic *const *)a;
    const Topic *right = *(Topic *const *)b;

    return compare_lines(&left->last_line, &right->last_line);
}

TopicState topic_get_state(void) {
    TopicState state = {
        .forgotten = __atomic_load_n(&forgotten, __ATOMIC_RELAXED),
        .history = history_max,
    };

    return state;
}

int topic_finish_load(const TopicState *state) {
    int err = 0;

    pthread_mutex_lock(&lock);

    // the last messages can be missing after a crash, and clients can have them.
    // their numbers are not used again even if the clock went back.
    if (last_loaded > 0 && last_sequence < last_loaded + SEQUENCE_JUMP)
        last_sequence = last_loaded + SEQUENCE_JUMP;

    forgotten = state != NULL ? state->forgotten : last_sequence;

    if (topic_count > 0) {
        size_t count = 0;
        Topic **topics = malloc(topic_count * sizeof(Topic *));

        if (topics != NULL) {
            for (size_t i = 0; i < bucket_count; i++) {
                for (Topic *t = buckets[i]; t != NULL; t = t->next)
                    topics[count++] = t;
            }

            qsort(topics, count, sizeof(Topic *), compare_last_lines);

            for (size_t i = 0; i < count; i++) {
                Topic *topic = topics[i];

                // it was full, so there were probably older ones
                if (state != NULL && topic->first_line != NULL &&
                    topic->line_count >= state->history &&
                    topic->dropped < topic->first_line->sequence)
                    topic->dropped = topic->first_line->sequence - 1;

                release_locked(topic);
            }
        } else {
            err = -1;
        }

        free(topics);
    }

    pthread_mutex_unlock(&lock);
    return err;
}

uint64_t topic_start_snapshot(void) {
    pthread_mutex_lock(&lock);
    storage_rotate();
    uint64_t sequence = last_sequence;
    pthread_mutex_unlock(&lock);

    return sequence;
}

int topic_copy_history(TopicCursor *cursor, uint64_t last, size_t max_length,
                       TopicLineFunction function, void *context) {
    size_t copied = 0;
    // empty buckets are not free either
    size_t steps = 4096;
    int result = 0;

    pthread_mutex_lock(&lock);

    // buckets can grow between two calls. topics of bucket i then stay there or
    // move forward to i + old count, so none of them is missed.
    while (result == 0 && cursor->bucket < bucket_count) {
        Topic *topic = NULL;

        if (copied >= max_length || steps-- == 0) {
            result = 1;
            break;
        }

        // the next id of this bucket, the last topic can be deleted by now
        for (Topic *t = buckets[cursor->bucket]; t != NULL; t = t->next) {
            if (t->id >= cursor->id && (topic == NULL || t->id < topic->id))
                topic = t;
        }

        if (topic == NULL) {
            cursor->bucket++;
            cursor->id = 0;
            cursor->sequence = 0;
            continue;
        }

        if (topic->id != cursor->id) {
            cursor->id = topic->id;
            cursor->sequence = 0;
        }

        HistoryLine *line = topic->first_line;

        while (line != NULL && line->sequence <= cursor->sequence)
            line = line->next;

        while (line != NULL && line->sequence <= last && copied < max_length) {
            if (function(context, line->sequence, line->data, line->length) <
                0) {
                result = -1;
                break;
            }

            copied += line->length;
            cursor->sequence = line->sequence;
            line = line->next;
        }

        if (line == NULL || line->sequence > last) {
            cursor->id++;
            cursor->sequence = 0;
        }
    }

    pthread_mutex_unlock(&lock);
    return result;
}
