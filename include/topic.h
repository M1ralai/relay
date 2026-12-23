#ifndef RELAY_TOPIC
#define RELAY_TOPIC

#include <stddef.h>
#include <stdint.h>

// interested workers are kept as bits of a uint64_t
#define MAX_WORKERS 64

#define TOPIC_NAME_MAX 256

// never reused, so a late message cannot reach subscribers of another topic
typedef uint32_t topic_id;

// topics without any client are kept only for their history. when there are more
// than this, the one that is unused for the longest time is deleted.
#ifndef HISTORY_TOPICS_MAX
#define HISTORY_TOPICS_MAX 10000
#endif

typedef struct Topic Topic;

// how many messages are kept for every topic, 0 keeps nothing. call it before
// any other function here.
void topic_set_history(uint32_t count);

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

// every published message has a sequence number, common for all topics.
// returns the last one: what comes later belongs to the new subscriber, what
// came before can only be in history.
// history is allocated here (NULL if there is nothing), caller frees it. if it
// does not fit into max_length then the oldest messages are left out.
uint64_t topic_subscribe(Topic *topic, uint32_t worker, size_t max_length,
                         char **history, size_t *length);
void topic_unsubscribe(Topic *topic, uint32_t worker);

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

#endif
