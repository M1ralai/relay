#ifndef RELAY_CLIENT
#define RELAY_CLIENT

#include <stddef.h>
#include <stdint.h>

// client side of the protocol. every publisher and subscriber is one connection
// that reconnects on its own: a publisher sends again what the server did not
// acknowledge, a subscriber continues after the last message it got.
//
// it does not depend on the other files of the server.

typedef struct {
    // NULL is localhost
    const char *host;
    uint32_t port;

    // 0: what is not acknowledged is sent again, it can arrive twice.
    // 1: never sent again, what was on its way can be lost.
    int at_most_once;

    // bytes waiting to be acknowledged, sending blocks after this
    uint32_t max_pending;

    // milliseconds: for connecting, and for how long the server can be silent
    // when an answer is expected
    uint32_t timeout;

    // milliseconds between two attempts to reconnect, doubles every time
    uint32_t min_backoff;
    uint32_t max_backoff;
} ClientConfig;

ClientConfig client_config_default(void);

typedef enum {
    RELAY_OK = 0,
    // it is closed, by us
    RELAY_CLOSED = -1,
    // the server refused something, trying again is useless. see the error text
    RELAY_REFUSED = -2,
    // not everything is acknowledged in time
    RELAY_TIMEOUT = -3,
    // a message has '\n' in it
    RELAY_NEWLINE = -4,
    // a message does not fit into --line-size of the server
    RELAY_TOO_LONG = -5,
    RELAY_NO_MEMORY = -6,
    // connection is lost, or could not be made
    RELAY_LOST = -7,
} RelayResult;

#define RELAY_ERROR_SIZE 256

typedef struct RelayPublisher RelayPublisher;
typedef struct RelaySubscriber RelaySubscriber;

// all functions of a publisher are thread safe, except free.

// waits for the first connection. on error returns NULL and writes the reason
// to error, it has RELAY_ERROR_SIZE bytes.
RelayPublisher *relay_pub_open(const ClientConfig *config, const char *topic,
                               char *error);

// queues one message, waits only while max_pending is full
int relay_pub_send(RelayPublisher *publisher, const char *data, size_t length);

// every line is a message, without its '\n'. the end of data without a '\n'
// waits for the rest of the line, or for flush or close.
int relay_pub_write(RelayPublisher *publisher, const char *data, size_t length);

// waits until everything before it is acknowledged. with at_most_once, until it
// is given to the system.
int relay_pub_flush(RelayPublisher *publisher);

// sends what is waiting, for at most timeout. others get RELAY_CLOSED. can be
// called again, returns the same.
int relay_pub_close(RelayPublisher *publisher);

// why it returned RELAY_REFUSED, error has RELAY_ERROR_SIZE bytes
void relay_pub_error(RelayPublisher *publisher, char *error);

// closes too. nobody can use it at the same time.
void relay_pub_free(RelayPublisher *publisher);

// these stay valid until the next receive
typedef struct {
    const char *topic;
    size_t topic_length;
    const char *data;
    size_t length;

    // grows with every message of the server, whatever the topic is
    uint64_t sequence;

    // messages before this are lost, or could be: history of the server was too
    // short, or it crashed
    int has_gap;
} RelayMessage;

// filter is a topic or a wildcard. after is the sequence number of the last
// known message, 0 starts with the whole history.
RelaySubscriber *relay_sub_open(const ClientConfig *config, const char *filter,
                                uint64_t after, char *error);

// waits for one message, reconnects if needed. only one thread at a time.
int relay_sub_receive(RelaySubscriber *subscriber, RelayMessage *message);

// valid after receive returned RELAY_REFUSED
const char *relay_sub_error(const RelaySubscriber *subscriber);

// receive returns RELAY_CLOSED, also if it is waiting now. thread safe.
void relay_sub_close(RelaySubscriber *subscriber);

// nobody can use it at the same time
void relay_sub_free(RelaySubscriber *subscriber);

#endif
