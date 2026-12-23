#ifndef RELAY_TOPIC
#define RELAY_TOPIC

#include <stddef.h>
#include <stdint.h>

#include "config.h"

// interested workers are kept as bits of a uint64_t
#define MAX_WORKERS 64

#define TOPIC_NAME_MAX 256

// never reused, so a late message cannot reach subscribers of another topic
typedef uint32_t topic_id;

typedef struct Topic Topic;

// call it before any other function here
void topic_init(const Config *config);

// a subscriber can also open a filter with wildcards, it is stored like a topic:
//   ev/+/nem   + matches exactly one level
//   ev/#       # matches the rest, also "ev" itself. must be the last level
//
// a topic exists while at least one client uses it or it has history. all functions are thread
// safe, but a Topic pointer is valid only between open and close.
Topic *topic_open(const char *name, size_t length);
void topic_close(Topic *topic);

topic_id topic_get_id(const Topic *topic);

// a small number for using topics as an array index. unlike id, it is given to
// another topic after this one is deleted.
uint32_t topic_get_slot(const Topic *topic);

uint32_t topic_hash(const char *name, size_t length);
int topic_has_name(const Topic *topic, const char *name, size_t length);
int topic_is_wildcard(const Topic *topic);
int topic_matches(const Topic *filter, const char *name, size_t length);

// every published message has a sequence number, common for all topics. it only
// grows and is never used again, also not after a restart: every start jumps
// far ahead.

typedef struct {
    // only what comes after this, 0 is the whole history
    uint64_t after;
    // most bytes of history, the oldest messages are left out
    size_t max_length;
    // write the sequence numbers too, see topic_number_lines
    int is_numbered;
} HistoryRequest;

typedef struct {
    // the last one: what comes later belongs to the new subscriber, what came
    // before can only be in history
    uint64_t sequence;

    // allocated here (NULL if there is nothing), caller frees it
    char *history;
    size_t length;

    // some messages after the wanted one are, or could be, gone. it is never 0
    // when something is missing, but can be 1 when nothing is.
    int has_gap;
} Joined;

Joined topic_subscribe(Topic *topic, uint32_t worker, HistoryRequest request);
void topic_unsubscribe(Topic *topic, uint32_t worker);

// "MSG <topic> <data>\n" lines become "MSG <sequence> <topic> <data>\n". first
// line has the number first, others follow it. out needs space for
// SEQUENCE_DIGITS + 1 more bytes for every line. returns the new length.
#define SEQUENCE_DIGITS 20
size_t topic_number_lines(char *out, uint64_t first, const char *lines,
                          size_t length);

// is there any reason to publish to this topic
int topic_is_wanted(Topic *topic);

typedef struct {
    topic_id id;
    uint32_t slot;
    uint64_t sequence;
    // bit i is set if worker i has at least one subscriber, wildcards included
    uint64_t workers;
} Published;

// gives a sequence number to the lines and saves them to history. takes the
// name because publisher can be already gone. lines must end with '\n'.
// line_count must be correct, counting them here would keep everybody waiting.
Published topic_publish(const char *name, size_t name_length, const char *lines,
                        size_t length, uint32_t line_count);

// the rest is for storage.h

// adds a saved line ("MSG <topic> <data>\n") to history. a line that is not
// newer than the last one of its topic is ignored, so the same line can come
// twice. returns 1 if it is not a valid line, -1 if there is no memory.
int topic_load(uint64_t sequence, const char *line, size_t length);

// what is known about the messages that are not in history anymore. it is only
// correct if everything was saved before the exit.
typedef struct {
    // every message that is missing without a trace is older than this
    uint64_t forgotten;
    // --history of that run
    uint32_t history;
} TopicState;

TopicState topic_get_state(void);

// call it once after the last line. state is from the last run, NULL if it did
// not exit normally. returns -1 if there is no memory.
int topic_finish_load(const TopicState *state);

// calls storage_rotate and returns the sequence number at that moment
uint64_t topic_start_snapshot(void);

// start with zeros
typedef struct {
    size_t bucket;
    topic_id id;
    uint64_t sequence;
} TopicCursor;

// returns -1 to stop
typedef int (*TopicLineFunction)(void *context, uint64_t sequence,
                                 const char *line, size_t length);

// calls the function with the lines up to last, but only around max_length
// bytes at once because it holds the lock. returns 1 if there is more, 0 at the
// end, -1 if the function did. can give a line more than once.
int topic_copy_history(TopicCursor *cursor, uint64_t last, size_t max_length,
                       TopicLineFunction function, void *context);

#endif
