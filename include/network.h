#ifndef RELAY_NETWORK
#define RELAY_NETWORK

#include <stddef.h>
#include <stdint.h>
#include <poll.h>

#include "subscribers.h"
#include "topic.h"

#ifndef POLL_SIZE
#define POLL_SIZE 1024
#endif

// used when --workers is given without a number
#ifndef DEFAULT_WORKERS
#define DEFAULT_WORKERS 4
#endif

// a client that falls behind more than this gets disconnected
#ifndef CLIENT_OUT_MAX
#define CLIENT_OUT_MAX (8u * 1024 * 1024)
#endif

typedef struct {
    Topic *topic;
    uint32_t hash;

    // only for subscribers: place in the row of this topic, and the last
    // message before subscribing. see SubscriberTable and topic_subscribe.
    uint32_t position;
    uint64_t joined_at;
} ClientTopic;

// bytes waiting for the socket to become writable
typedef struct {
    char *data;
    size_t start;
    size_t len;
    size_t capacity;

    // system had no memory for sending. socket can still look writable, so it
    // is tried again after a while instead of waiting for POLLOUT.
    int is_starved;
} OutBuffer;

typedef enum {
    UNDEFINED = 0,
    PUB = 1,
    SUB = 2,
} ClientRole;

typedef struct {
    ClientRole role;

    ClientTopic *topics;
    uint32_t topic_count;
    uint32_t topic_capacity;

    // hash table for finding a topic by name: index in topics + 1, 0 is empty.
    // size is a power of two and at least half of it is empty.
    uint32_t *topic_table;
    uint32_t topic_table_size;

    // last published message that is sent to this client
    uint64_t received;

    // beginning of a line, the rest of it has not arrived yet
    char *inbuf;
    size_t in_len;

    // how much to read at once, see finish_input
    size_t read_size;

    // not read until the mailboxes have space again
    int is_paused;

    // not read anymore, it is released after everything in out is sent
    int is_closing;

    OutBuffer out;
} Client;

typedef struct {
    Client clients[POLL_SIZE];
    struct pollfd fds[POLL_SIZE];

    uint32_t count;
    uint32_t paused_count;
    // paused clients take turns, this one was the last
    uint32_t last_resumed;

    // is there a client with a starved buffer
    int has_starved;

    // see event.h. fds[i].events is what is registered there now
    int loop;

    // what is read from the client that is handled now. there is only one, so
    // it can be much bigger than the buffers of the clients.
    char *input;
    size_t input_start;
    size_t input_len;
    // did the last read fill all the space, and how many publishes and answers
    // came from it
    int input_was_full;
    uint32_t input_actions;

    // place of a descriptor in the arrays above, 0 if it is not there. only
    // clients are here, the first poll entry is not a client.
    uint32_t *index_of;
    size_t index_capacity;

    SubscriberTable subscribers;

    // which worker owns these clients, 0 without workers
    uint32_t worker;
}Connection;

typedef struct {
    int server_fd;
    int use_workers;
    uint32_t worker_count;

    // messages kept per topic for new subscribers, 0 disables it
    uint32_t history;
    int master_fd;

    Connection *conn;
} Server;

Server make_server(void);
int server_las(Server *srv, uint16_t port);
void server_close(Server *srv);

#endif
