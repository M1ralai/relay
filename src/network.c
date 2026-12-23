#include "network.h"
#include "event.h"
#include "log.h"
#include "mailbox.h"
#include "storage.h"

// master only accepts connections, gives them to workers and replaces the
// failed workers. published messages never pass through it: workers leave them
// directly to the workers that have a subscriber for that topic, see mailbox.h.

// some parts of the implementation are unnecessarily long, but
// i don't want to introduce functions just to reduce line count.
// i prefer keeping the actual control flow visible and separating
// operations only when they have a distinct responsibility or
// need to be reused.

// small helper functions may be defined as static inline where
// it makes sense.

// every line from server starts with one of these, so an answer cannot be
// confused with a message:
//   +OK <text>            command is accepted
//   -ERR <text>           command is rejected
//   MSG <topic> <data>    published message, MSG <sequence> <topic> <data>
//                         after SEQ

// GENERAL TODO LIST
//
// Benchmark:
// TODO: Define equivalent single-thread and multi-thread
//       benchmark conditions.
// TODO: Measure throughput, latency and resource consumption.
// TODO: Evaluate IPC overhead and worker assignment strategies.

#include <errno.h>
#include <pthread.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

// how long to wait before trying again when there is no fd or memory for a new
// client or worker
#define RETRY_MS 100

// same thing for sending. shorter, because clients are waiting for the data
#define STARVED_RETRY_MS 10

// most messages to read from a channel after one wait, others should not wait
// for too long
#define CHANNEL_READ_MAX 16

// most ready descriptors to handle in one round
#define READY_MAX 256

// drained buffers bigger than this are given back
#define OUT_KEEP_MAX (64u * 1024)

// there is one server in a process, topics and mailboxes are also shared. set by
// server_las before any thread, then nobody changes it.
static Config config;
// most bytes of lines in one publish
static size_t publish_size;

typedef enum {
    CLIENT_ERROR = -2,
    CLIENT_DISCONNECTED = -1,
    CLIENT_OK = 0,
    CLIENT_PUBLISHED = 1,
} ClientEvent;

typedef enum {
    WORKER_ADD,
    WORKER_AVAILABLE,
    // last message of master, see stop_worker
    WORKER_STOP,
} WorkerMessageType;

typedef struct {
    WorkerMessageType type;
    int fd;
} WorkerMessage;

// consecutive lines of the same topic, what handle_input wants to publish
typedef struct {
    size_t length;
    // how many lines, so nobody has to count them while holding a lock
    uint32_t count;
    // publish_size bytes, belongs to the connection
    char *data;
} PublishLines;

// one end of a worker <-> master socketpair, both ends are non-blocking
typedef struct {
    WorkerMessage in;
    size_t in_len;
    OutBuffer out;
} Channel;

typedef struct {
    pthread_t thread;
    // 0 after a failure, until a new worker starts in the same place
    int running;
    uint32_t count;
    Channel channel;
} WorkerInfo;

typedef struct {
    Connection conn;
    Channel master;

    // others wake us up with this, see event_add_wake
    int wake;

    int error;
    // master will not send anything else
    int is_stopped;
} Worker;

static int set_blocking(int fd, int blocking) {
    if (socket_set_blocking(fd, blocking) < 0) {
        log_errno("set_blocking");
        return -1;
    }

    return 0;
}

// every socket that we send to needs this, see block_size in config.h
static int prepare_socket(int fd) {
    int size = (int)config.block_size;

    // linux and windows do not let us change it, but there send always tells how
    // much it took
    if (setsockopt(fd, SOL_SOCKET, SO_SNDLOWAT, &size, sizeof(size)) < 0 &&
        errno != ENOPROTOOPT) {
        log_errno("setsockopt");
        return -1;
    }

    return set_blocking(fd, 0);
}

static int prepare_client(int fd) {
#ifdef __APPLE__
    int size = (int)config.kernel_buffer;

    if (setsockopt(fd, SOL_SOCKET, SO_SNDBUF, &size, sizeof(size)) < 0) {
        log_errno("setsockopt");
        return -1;
    }
#endif

    return prepare_socket(fd);
}

// returns how much the socket accepted, -1 if it is not usable anymore
static ssize_t send_some(int fd, const char *data, size_t length,
                         int *is_starved) {
    size_t sent = 0;

    *is_starved = 0;

    while (sent < length) {
        size_t size = length - sent < config.block_size ? length - sent : config.block_size;
        ssize_t ns = -1;

#ifdef RELAY_TEST_NO_MEMORY
        // only for tests: some of the sends fail
        if (rand() % 4 == 0)
            errno = ENOBUFS;
        else
#endif
            ns = send(fd, data + sent, size, 0);

        if (ns < 0) {
            if (errno == EINTR)
                continue;
            if (errno == EAGAIN || errno == EWOULDBLOCK)
                break;
            // not a problem of this socket, everybody shares that memory
            if (errno == ENOBUFS || errno == ENOMEM) {
                *is_starved = 1;
                break;
            }
            log_errno("send");
            return -1;
        }
        if (ns == 0)
            return -1;

        sent += (size_t)ns;
    }

    return (ssize_t)sent;
}

// what the socket does not accept stays for the next POLLOUT. or for the next
// try, if buffer is starved.
static int flush_buffer(int fd, OutBuffer *out) {
    if (out->len > 0) {
        ssize_t sent = send_some(fd, out->data + out->start, out->len,
                                 &out->is_starved);

        if (sent < 0)
            return -1;

        out->start += (size_t)sent;
        out->len -= (size_t)sent;

        if (out->len > 0)
            return 0;
    }

    out->is_starved = 0;
    out->start = 0;

    if (out->capacity > OUT_KEEP_MAX) {
        free(out->data);
        out->data = NULL;
        out->capacity = 0;
    }

    return 0;
}

// never blocks. callers check out->len against their own limit.
static int send_message(int fd, OutBuffer *out, const void *message,
                        size_t message_len) {
    const char *data = message;

    // most of the time nothing is waiting and the socket accepts all of it, so
    // the buffer is only for the rest. if there was already something then
    // poll will tell when to continue.
    if (out->len == 0) {
        ssize_t sent = send_some(fd, data, message_len, &out->is_starved);

        if (sent < 0)
            return -1;

        data += sent;
        message_len -= (size_t)sent;
        out->start = 0;

        if (message_len == 0)
            return 0;
    }

    size_t needed = out->len + message_len;

    if (out->start + needed > out->capacity) {
        // move the data to the front only if at least half of the buffer is
        // free, otherwise every small message could move the whole buffer
        if (needed <= out->capacity / 2) {
            memmove(out->data, out->data + out->start, out->len);
        } else {
            size_t capacity = out->capacity ? out->capacity : 2048;

            while (capacity < needed)
                capacity *= 2;
            if (capacity == out->capacity)
                capacity *= 2;

            char *grown = malloc(capacity);

            if (grown == NULL) {
                log_errno("malloc");
                return -1;
            }

            if (out->len > 0)
                memcpy(grown, out->data + out->start, out->len);

            free(out->data);
            out->data = grown;
            out->capacity = capacity;
        }

        out->start = 0;
    }

    memcpy(out->data + out->start + out->len, data, message_len);
    out->len += message_len;

    return 0;
}

// changes what we wait for, system call is made only if it is different
static int watch(Connection *conn, uint32_t i, short events) {
    if (conn->fds[i].events == events)
        return 0;

    if (event_change(conn->loop, conn->fds[i].fd, conn->fds[i].events, events) <
        0) {
        log_errno("event_change");
        return -1;
    }

    conn->fds[i].events = events;
    return 0;
}

// what we wait for depends on the client's state, call this after changing it
static int watch_client(Connection *conn, uint32_t i) {
    Client *client = &conn->clients[i];
    short events = 0;

    if (!client->is_paused && !client->is_closing)
        events |= POLLIN;
    if (client->out.is_starved)
        conn->has_starved = 1;
    // a closing one is released with this event, even if nothing is left
    else if (client->out.len > 0 || client->is_closing)
        events |= POLLOUT;

    return watch(conn, i, events);
}

// for callers that cannot remove it. the next wait reports this socket and it is
// released from the normal disconnect path.
static void end_client(Connection *conn, uint32_t i) {
    shutdown(conn->fds[i].fd, SHUT_RDWR);
    event_expect_end(conn->loop, conn->fds[i].fd);
}

// call this once in every round while there is a starved client
static void retry_clients(Connection *conn) {
    conn->has_starved = 0;

    // stops at the first one that fails again, others would fail too
    for (uint32_t i = 1; i < conn->count && !conn->has_starved; i++) {
        if (!conn->clients[i].out.is_starved)
            continue;

        // if there is an error then POLLOUT reports it again, and the client is
        // released from the normal disconnect path
        flush_buffer(conn->fds[i].fd, &conn->clients[i].out);

        if (watch_client(conn, i) < 0)
            end_client(conn, i);
    }
}

static void free_connection(Connection *conn) {
    if (conn->loop >= 0)
        event_close(conn->loop);

    subscribers_free(&conn->subscribers);
    free(conn->input);
    free(conn->output);
    free(conn->numbered);
    free(conn->clients);
    free(conn->fds);
    free(conn->index_of);
    conn->loop = -1;
    conn->input = NULL;
    conn->output = NULL;
    conn->numbered = NULL;
    conn->numbered_capacity = 0;
    conn->clients = NULL;
    conn->fds = NULL;
    conn->index_of = NULL;
    conn->index_capacity = 0;
}

// first_fd is master for a worker, listener without workers
static int open_connection(Connection *conn, int first_fd) {
    size_t count = (size_t)config.max_clients + 1;

    conn->loop = -1;
    conn->input = malloc(publish_size);
    conn->output = malloc(publish_size);
    conn->clients = calloc(count, sizeof(*conn->clients));
    conn->fds = calloc(count, sizeof(*conn->fds));

    if (conn->input == NULL || conn->output == NULL || conn->clients == NULL ||
        conn->fds == NULL) {
        log_errno("malloc");
        free_connection(conn);
        return -1;
    }

    conn->loop = event_open();

    if (conn->loop < 0) {
        log_errno("event_open");
        free_connection(conn);
        return -1;
    }

    conn->count = 1;
    conn->fds[0].fd = first_fd;
    conn->fds[0].events = 0;

    if (watch(conn, 0, POLLIN) < 0) {
        free_connection(conn);
        return -1;
    }

    return 0;
}

static int send_client(Connection *conn, uint32_t i, const char *message,
                       size_t length) {
    OutBuffer *out = &conn->clients[i].out;

    if (out->len + length > config.client_buffer) {
        log_line("client is too slow");
        return -1;
    }

    if (send_message(conn->fds[i].fd, out, message, length) < 0)
        return -1;

    return watch_client(conn, i);
}

static int send_control(int channel_fd, Channel *channel,
                        WorkerMessageType type, int client_fd) {
    WorkerMessage message = {.type = type, .fd = client_fd};

    return send_message(channel_fd, &channel->out, &message, sizeof(message));
}

static inline int worker_available(int master_fd, Channel *master) {
    return send_control(master_fd, master, WORKER_AVAILABLE, -1);
}

// socketpair uses SOCK_STREAM: one recv is not necessarily one whole message.
// returns 1 when channel->in is a complete message (valid until the next call),
// 0 when the rest of it has not arrived yet, -1 when the other end is gone.
static int receive_message(int fd, Channel *channel) {
    while (channel->in_len < sizeof(channel->in)) {
        ssize_t nr = recv(fd, (char *)&channel->in + channel->in_len,
                          sizeof(channel->in) - channel->in_len, 0);

        if (nr < 0) {
            if (errno == EINTR)
                continue;
            if (errno == EAGAIN || errno == EWOULDBLOCK)
                return 0;

            log_errno("channel recv");
            return -1;
        }

        if (nr == 0)
            return -1;

        channel->in_len += (size_t)nr;
    }

    channel->in_len = 0;
    return 1;
}

// publishers are paused when they have something to say but a mailbox is full,
// tcp slows them down for us.
static int pause_client(Connection *conn, uint32_t i) {
    conn->clients[i].is_paused = 1;
    conn->paused_count++;

    return watch_client(conn, i);
}

// there must be at least one paused client. it was paused because it had
// something to read, so it can be handled without waiting for the event again.
static uint32_t resume_next_client(Connection *conn) {
    uint32_t i = conn->last_resumed;

    do {
        i = i + 1 < conn->count ? i + 1 : 1;
    } while (!conn->clients[i].is_paused);

    conn->last_resumed = i;
    conn->clients[i].is_paused = 0;
    conn->paused_count--;
    conn->fds[i].revents = watch_client(conn, i) < 0 ? POLLERR : POLLIN;

    return i;
}

// remembers where the descriptor is, index 0 forgets it
static int set_index(Connection *conn, int fd, uint32_t index) {
    size_t position = (size_t)fd;

    if (position >= conn->index_capacity) {
        size_t capacity = conn->index_capacity ? conn->index_capacity : 64;

        while (capacity <= position)
            capacity *= 2;

        uint32_t *index_of =
            realloc(conn->index_of, capacity * sizeof(*index_of));

        if (index_of == NULL) {
            log_errno("realloc");
            return -1;
        }

        memset(index_of + conn->index_capacity, 0,
               (capacity - conn->index_capacity) * sizeof(*index_of));
        conn->index_of = index_of;
        conn->index_capacity = capacity;
    }

    conn->index_of[position] = index;
    return 0;
}

static uint32_t get_index(const Connection *conn, int fd) {
    return (size_t)fd < conn->index_capacity ? conn->index_of[fd] : 0;
}

// waits, then writes the results to revents of every ready entry. clients that
// have something are listed in ready, once for each of them.
static int wait_clients(Connection *conn, int *ready, int timeout_ms) {
    struct pollfd results[READY_MAX];
    int count = event_wait(conn->loop, results, READY_MAX, timeout_ms);
    int ready_count = 0;

    conn->fds[0].revents = 0;

    for (int i = 0; i < count; i++) {
        if (results[i].fd == conn->fds[0].fd) {
            conn->fds[0].revents |= results[i].revents;
            continue;
        }

        uint32_t index = get_index(conn, results[i].fd);

        if (index == 0)
            continue;
        if (conn->fds[index].revents == 0)
            ready[ready_count++] = results[i].fd;

        conn->fds[index].revents |= results[i].revents;
    }

    return count < 0 ? -1 : ready_count;
}

static void leave_topics(Connection *conn, uint32_t i) {
    Client *client = &conn->clients[i];

    for (uint32_t j = 0; j < client->topic_count; j++) {
        ClientTopic *own = &client->topics[j];

        if (client->role == SUB) {
            Subscriber moved;

            // another client took the empty place, tell it
            if (subscribers_remove(&conn->subscribers,
                                   topic_get_slot(own->topic), own->position,
                                   &moved)) {
                Client *other = &conn->clients[get_index(conn, moved.fd)];

                other->topics[moved.topic_index].position = own->position;
            }

            topic_unsubscribe(own->topic, conn->worker);
        }

        topic_close(own->topic);
    }

    free(client->topics);
    free(client->topic_table);
    client->topics = NULL;
    client->topic_table = NULL;
    client->topic_count = 0;
    client->topic_capacity = 0;
    client->topic_table_size = 0;
    client->role = UNDEFINED;
}

static void close_client(Connection *conn, uint32_t i) {
    if (conn->clients[i].is_paused)
        conn->paused_count--;

    leave_topics(conn, i);
    // before close, another thread can get the same number after that
    set_index(conn, conn->fds[i].fd, 0);
    event_forget(conn->loop, conn->fds[i].fd);
    socket_close(conn->fds[i].fd);
    free(conn->clients[i].inbuf);
    free(conn->clients[i].out.data);
}

// closes everything except the first entry, it belongs to the caller
static void close_connection(Connection *conn) {
    for (uint32_t i = 1; i < conn->count; i++)
        close_client(conn, i);

    conn->count = 1;
    free_connection(conn);
}

static ClientEvent remove_client(Connection *con, uint32_t i) {
    close_client(con, i);

    con->count--;

    // last client moves to the empty place
    if (i != con->count) {
        con->fds[i] = con->fds[con->count];
        con->clients[i] = con->clients[con->count];
        con->index_of[con->fds[i].fd] = i;
    }

    return CLIENT_DISCONNECTED;
}

// name starts after "MSG " and ends with a space
static inline size_t message_name_length(const char *buffer, size_t length) {
    const char *name = buffer + 4;

    return (size_t)((const char *)memchr(name, ' ', length - 4) - name);
}

// writes the lines with numbers once for all the clients that want it
static int number_lines(Connection *conn, uint64_t sequence, uint32_t line_count,
                        const char *buffer, size_t length) {
    if (conn->numbered_len > 0)
        return 0;

    size_t needed = length + (size_t)line_count * (SEQUENCE_DIGITS + 1);

    if (needed > conn->numbered_capacity) {
        char *grown = realloc(conn->numbered, needed);

        if (grown == NULL) {
            log_errno("realloc");
            return -1;
        }

        conn->numbered = grown;
        conn->numbered_capacity = needed;
    }

    conn->numbered_len = topic_number_lines(
        conn->numbered, sequence - line_count + 1, buffer, length);
    return 0;
}

static void send_row(Connection *conn, uint32_t slot, uint64_t sequence,
                     uint32_t line_count, const char *buffer, size_t length) {
    uint32_t n = 0;

    while (n < conn->subscribers.rows[slot].count) {
        Subscriber *subscriber = &conn->subscribers.rows[slot].subscribers[n];
        uint32_t i = get_index(conn, subscriber->fd);
        Client *client = &conn->clients[i];

        // it was on the way while client was subscribing, history already has
        // it. or client got it with another subscription.
        if (sequence <= client->topics[subscriber->topic_index].joined_at ||
            client->received == sequence) {
            n++;
            continue;
        }

        client->received = sequence;

        int err = 0;

        if (!client->is_numbered)
            err = send_client(conn, i, buffer, length);
        else if (number_lines(conn, sequence, line_count, buffer, length) < 0)
            err = -1;
        else
            err = send_client(conn, i, conn->numbered, conn->numbered_len);

        if (err == 0) {
            n++;
        } else {
            log_line("subscriber send failed");

            // do not remove it here, callers are iterating over the clients.
            // after shutdown the next wait reports this socket and it is
            // released from the normal disconnect path.
            // last one of the row moves to this place, so n stays the same.
            leave_topics(conn, i);
            client->out.len = 0;
            watch_client(conn, i);
            end_client(conn, i);
        }
    }
}

// buffer is one or more "MSG <topic> <data>\n" lines of the same topic. client
// gets it once, even if more than one of its subscriptions match.
static void broadcast(Connection *conn, topic_id topic, uint32_t slot,
                      uint64_t sequence, uint32_t line_count,
                      const char *buffer, size_t length) {
    conn->numbered_len = 0;

    if (subscribers_get(&conn->subscribers, slot, topic) != NULL)
        send_row(conn, slot, sequence, line_count, buffer, length);

    const SlotList *matches =
        subscribers_match(&conn->subscribers, slot, topic, buffer + 4,
                          message_name_length(buffer, length));

    if (matches == NULL) {
        log_errno("subscribers_match");
        return;
    }

    for (uint32_t i = 0; i < matches->count; i++)
        send_row(conn, matches->slots[i], sequence, line_count, buffer,
                 length);
}

// takes whatever tcp gives us. one recv can carry half a line or many lines,
// handle_input decides that.
static ClientEvent read_client(Connection *conn, uint32_t i) {
    Client *client = &conn->clients[i];
    size_t size = client->read_size;

    // never more than one publish can carry, handle_input depends on this
    if (size > publish_size - client->in_len)
        size = publish_size - client->in_len;

    // continue from the line that was not complete, see finish_input
    memcpy(conn->input, client->inbuf, client->in_len);
    conn->input_start = 0;
    conn->input_len = client->in_len;
    conn->input_was_full = 0;
    conn->input_actions = 0;

    ssize_t nr =
        recv(conn->fds[i].fd, conn->input + conn->input_len, size, 0);

    if (nr < 0) {
        if (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK)
            return CLIENT_OK;

        log_errno("recv");
        return CLIENT_ERROR;
    }

    if (nr == 0) {
        log_line("client disconnected");
        return CLIENT_DISCONNECTED;
    }

    conn->input_len += (size_t)nr;
    conn->input_was_full = (size_t)nr == size;

    return CLIENT_OK;
}

// all the lines are handled, only an incomplete one can be left
static void finish_input(Connection *conn, Client *client) {
    client->in_len = conn->input_len - conn->input_start;
    memcpy(client->inbuf, conn->input + conn->input_start, client->in_len);

    // a big read is good only if it becomes big publishes. when topic changes
    // in every line it is hundreds of small ones, and everybody else would wait
    // until all of them are sent.
    size_t expected = client->read_size / config.line_size;

    if (conn->input_actions > 2 * expected) {
        if (client->read_size > config.line_size)
            client->read_size /= 2;

    } else if (conn->input_actions <= expected && conn->input_was_full &&
               client->read_size < config.block_size) {
        client->read_size *= 2;
    }
}

static ClientTopic *find_topic(Client *client, const char *name,
                               size_t length) {
    if (client->topic_count == 0)
        return NULL;

    uint32_t mask = client->topic_table_size - 1;
    uint32_t hash = topic_hash(name, length);

    for (uint32_t i = hash & mask; client->topic_table[i] != 0;
         i = (i + 1) & mask) {
        ClientTopic *own = &client->topics[client->topic_table[i] - 1];

        if (own->hash == hash && topic_has_name(own->topic, name, length))
            return own;
    }

    return NULL;
}

static void add_to_table(Client *client, uint32_t index) {
    uint32_t mask = client->topic_table_size - 1;
    uint32_t i = client->topics[index].hash & mask;

    while (client->topic_table[i] != 0)
        i = (i + 1) & mask;

    client->topic_table[i] = index + 1;
}

// makes space for one more topic
static int reserve_topic(Client *client) {
    if (client->topic_count < client->topic_capacity)
        return 0;

    uint32_t capacity = client->topic_capacity ? client->topic_capacity * 2 : 4;
    ClientTopic *topics = realloc(client->topics, capacity * sizeof(*topics));

    if (topics == NULL)
        return -1;

    client->topics = topics;

    uint32_t *table = calloc((size_t)capacity * 2, sizeof(*table));

    if (table == NULL)
        return -1;

    free(client->topic_table);
    client->topic_table = table;
    client->topic_table_size = capacity * 2;
    client->topic_capacity = capacity;

    for (uint32_t i = 0; i < client->topic_count; i++)
        add_to_table(client, i);

    return 0;
}

typedef struct {
    // for the answers that are not constant
    char text[64];
    char *history;
    size_t history_length;
} Answer;

static int parse_sequence(const char *text, size_t length, uint64_t *sequence) {
    uint64_t value = 0;

    // 19 digits always fit
    if (length == 0 || length >= SEQUENCE_DIGITS)
        return -1;

    for (size_t i = 0; i < length; i++) {
        if (text[i] < '0' || text[i] > '9')
            return -1;
        value = value * 10 + (uint64_t)(text[i] - '0');
    }

    *sequence = value;
    return 0;
}

// "SYNC <token>" is answered with "+OK <token>". lines are handled in order, so
// everything that client published before it is accepted at that point.
static const char *sync_client(const char *line, size_t length,
                               Answer *answer) {
    const char *token = line + 5;
    size_t token_length = length - 5;

    if (token_length == 0 || token_length > 32)
        return "-ERR expected SYNC <token>, at most 32 characters\n";

    for (size_t i = 0; i < token_length; i++) {
        if ((unsigned char)token[i] <= ' ' || token[i] == 127)
            return "-ERR invalid character in token\n";
    }

    snprintf(answer->text, sizeof(answer->text), "+OK %.*s\n",
             (int)token_length, token);
    return answer->text;
}

// handles "PUB <topic>" and "SUB <topic>", line comes without its ending. can
// be used many times by the same client, but always with the same role.
// "SUB <topic> FROM <sequence>" is for the clients with numbers.
// returns the answer for the client. history must be sent after the answer and
// freed by the caller.
static const char *join_topic(Connection *conn, uint32_t i, const char *line,
                              size_t length, Answer *answer) {
    Client *client = &conn->clients[i];
    ClientRole role = UNDEFINED;

    if (length >= 4 && !memcmp(line, "PUB ", 4))
        role = PUB;
    else if (length >= 4 && !memcmp(line, "SUB ", 4))
        role = SUB;

    if (role == UNDEFINED)
        return "-ERR invalid role, expected PUB <topic> or SUB <topic>\n";

    if (client->role != UNDEFINED && client->role != role)
        return "-ERR invalid role, PUB and SUB cannot be used together\n";

    const char *name = line + 4;
    size_t name_length = length - 4;
    const char *space = memchr(name, ' ', name_length);
    uint64_t after = 0;

    if (role == SUB && client->is_numbered && space != NULL) {
        size_t rest = name_length - (size_t)(space - name);

        if (rest < 7 || memcmp(space, " FROM ", 6) != 0 ||
            parse_sequence(space + 6, rest - 6, &after) < 0)
            return "-ERR expected SUB <topic> FROM <sequence>\n";

        name_length = (size_t)(space - name);
    }

    if (name_length == 0 || name_length > TOPIC_NAME_MAX)
        return "-ERR invalid topic length\n";

    for (size_t j = 0; j < name_length; j++) {
        if ((unsigned char)name[j] <= ' ' || name[j] == 127)
            return "-ERR invalid character in topic\n";

        if (name[j] != '+' && name[j] != '#')
            continue;

        if (role == PUB)
            return "-ERR wildcards are only for SUB\n";

        // wildcard must fill its level, and # must be the last one
        int is_last = j + 1 == name_length;

        if ((j > 0 && name[j - 1] != '/') || (!is_last && name[j + 1] != '/') ||
            (name[j] == '#' && !is_last))
            return "-ERR invalid wildcard\n";
    }

    ClientTopic *joined_topic = find_topic(client, name, name_length);
    int has_gap = 0;

    // joining the same topic again changes nothing
    if (joined_topic == NULL) {
        Topic *topic = NULL;

        if (reserve_topic(client) == 0)
            topic = topic_open(name, name_length);
        if (topic == NULL)
            return "-ERR topic could not be created\n";

        uint32_t index = client->topic_count;
        ClientTopic *own = &client->topics[index];

        own->topic = topic;
        own->hash = topic_hash(name, name_length);
        own->position = 0;
        own->joined_at = 0;

        Subscriber subscriber = {.fd = conn->fds[i].fd, .topic_index = index};

        if (role == SUB && subscribers_add(&conn->subscribers, topic,
                                           subscriber, &own->position) < 0) {
            topic_close(topic);
            return "-ERR topic could not be created\n";
        }

        client->topic_count++;
        client->role = role;
        add_to_table(client, index);

        // must be visible before the answer. a publish that comes after client
        // reads the answer has to be routed to this worker.
        // history can use half of the free space, so a long one does not make
        // us disconnect the client.
        if (role == SUB) {
            HistoryRequest request = {
                .after = after,
                .max_length = (config.client_buffer - client->out.len) / 2,
                .is_numbered = client->is_numbered,
            };
            Joined joined = topic_subscribe(topic, conn->worker, request);

            own->joined_at = joined.sequence;
            has_gap = joined.has_gap;
            answer->history = joined.history;
            answer->history_length = joined.length;
        }

        joined_topic = own;
    }

    if (role == SUB && client->is_numbered) {
        snprintf(answer->text, sizeof(answer->text), "+OK %llu %s\n",
                 (unsigned long long)joined_topic->joined_at,
                 has_gap ? "gap" : "complete");
        return answer->text;
    }

    return role == PUB ? "+OK successfully been a publisher\n"
                       : "+OK successfully been a subscriber\n";
}

// consumes the complete lines of the last read, an incomplete last line stays
// in the client until the rest of it arrives.
// CLIENT_PUBLISHED means there can be more lines, call it again after
// publishing. a message has only one topic, so it stops when topic changes.
static ClientEvent handle_input(Connection *conn, uint32_t i,
                                PublishLines *published) {
    Client *client = &conn->clients[i];
    ClientTopic *current = NULL;
    char *newline;

    published->length = 0;
    published->count = 0;

    while ((newline = memchr(conn->input + conn->input_start, '\n',
                             conn->input_len - conn->input_start)) != NULL) {
        const char *line = conn->input + conn->input_start;
        const char *message = NULL;
        Answer answer = {.history = NULL};
        size_t length = (size_t)(newline - line);

        // too long, it is handled below like the ones without an end
        if (length >= config.line_size)
            break;

        int is_sync = length >= 5 && !memcmp(line, "SYNC ", 5);
        int is_command = is_sync ||
                         (length >= 4 && (!memcmp(line, "PUB ", 4) ||
                                          !memcmp(line, "SUB ", 4)));

        if (client->role == PUB && length >= 5 && !memcmp(line, "SEND ", 5)) {
            const char *name = line + 5;
            const char *space = memchr(name, ' ', length - 5);
            ClientTopic *topic = NULL;

            if (space != NULL)
                topic = find_topic(client, name, (size_t)(space - name));

            if (topic != NULL) {
                if (current != NULL && current != topic)
                    break;

                // no subscriber and no history, drop it here
                if (current == NULL && !topic_is_wanted(topic->topic)) {
                    conn->input_start += length + 1;
                    continue;
                }

                // subscribers get "MSG <topic> <data>\n", so only the command
                // changes and it is shorter than SEND. consecutive lines of
                // the same topic are collected in one message, less ipc.
                memcpy(published->data + published->length, "MSG ", 4);
                memcpy(published->data + published->length + 4, name,
                       length - 4);
                published->length += length;
                published->count++;
                current = topic;
                conn->input_start += length + 1;
                continue;
            }

            message = space == NULL
                          ? "-ERR invalid command, expected SEND <topic> <data>\n"
                          : "-ERR you are not a publisher of this topic\n";

        } else if (client->role == PUB && !is_command) {
            message = "-ERR invalid command, expected SEND <topic> <data>\n";

        } else if (client->role == SUB && !is_command) {
            message = "-ERR you cannot send anything when you are "
                      "subscriber wait for data bitch\n";
        }

        // publish what we have first, this line is handled in the next call.
        // joining a topic can also move the array that current points to.
        if (current != NULL)
            break;

        conn->input_start += length + 1;

        if (message == NULL) {
            if (length > 0 && line[length - 1] == '\r')
                length--;

            if (is_sync) {
                message = sync_client(line, length, &answer);
            } else if (client->role == UNDEFINED && length == 3 &&
                       !memcmp(line, "SEQ", 3)) {
                client->is_numbered = 1;
                message = "+OK messages have sequence numbers\n";
            } else {
                message = join_topic(conn, i, line, length, &answer);
            }
        }

        conn->input_actions++;

        int err = send_client(conn, i, message, strlen(message));

        if (err == 0 && answer.history != NULL)
            err = send_client(conn, i, answer.history, answer.history_length);

        free(answer.history);

        if (err < 0)
            return CLIENT_ERROR;
    }

    if (current != NULL) {
        conn->input_actions++;
        return CLIENT_PUBLISHED;
    }

    if (conn->input_len - conn->input_start >= config.line_size) {
        const char *message = "-ERR line is too long\n";

        if (send_client(conn, i, message, strlen(message)) < 0 ||
            client->out.len == 0)
            return CLIENT_ERROR;

        // socket did not accept the answer yet, closing now would lose it
        leave_topics(conn, i);
        client->is_closing = 1;

        return watch_client(conn, i) < 0 ? CLIENT_ERROR : CLIENT_OK;
    }

    finish_input(conn, client);
    return CLIENT_OK;
}

// only decides what to do with the poll event
static ClientEvent handle_client(Connection *conn, uint32_t i,
                                 PublishLines *published) {
    if (conn->fds[i].revents & (POLLERR | POLLNVAL)) {
        log_line("client socket error occurred");
        return CLIENT_ERROR;
    }

    if ((conn->fds[i].revents & POLLOUT) &&
        (flush_buffer(conn->fds[i].fd, &conn->clients[i].out) < 0 ||
         watch_client(conn, i) < 0))
        return CLIENT_ERROR;

    if (conn->clients[i].is_closing)
        return conn->clients[i].out.len > 0 ? CLIENT_OK : CLIENT_DISCONNECTED;

    if (conn->fds[i].revents & POLLIN) {
        ClientEvent event = read_client(conn, i);

        if (event < 0)
            return event;

        return handle_input(conn, i, published);
    }

    if (conn->fds[i].revents & POLLHUP) {
        log_line("client disconnected");
        return CLIENT_DISCONNECTED;
    }

    return CLIENT_OK;
}

// owns new_socket after this call, closes it on failure
static ClientEvent add_client(Connection *conn, int new_socket) {
    uint32_t i = conn->count;
    char *inbuf = malloc(config.line_size);

    if (inbuf == NULL || prepare_client(new_socket) < 0) {
        free(inbuf);
        socket_close(new_socket);
        return CLIENT_ERROR;
    }

    conn->fds[i].fd = new_socket;
    conn->fds[i].events = 0;
    conn->fds[i].revents = 0;

    conn->clients[i].role = UNDEFINED;
    conn->clients[i].topics = NULL;
    conn->clients[i].topic_count = 0;
    conn->clients[i].topic_capacity = 0;
    conn->clients[i].topic_table = NULL;
    conn->clients[i].topic_table_size = 0;
    conn->clients[i].received = 0;
    conn->clients[i].inbuf = inbuf;
    conn->clients[i].in_len = 0;
    conn->clients[i].read_size = config.line_size;
    conn->clients[i].is_numbered = 0;
    conn->clients[i].is_paused = 0;
    conn->clients[i].is_closing = 0;
    conn->clients[i].out = (OutBuffer){0};

    conn->count++;

    if (set_index(conn, new_socket, i) < 0 || watch_client(conn, i) < 0) {
        remove_client(conn, i);
        return CLIENT_ERROR;
    }

    char message[64];

    snprintf(message, sizeof(message), "+OK relay line=%u\n", config.line_size);

    if (send_client(conn, i, message, strlen(message)) < 0) {
        remove_client(conn, i);
        return CLIENT_ERROR;
    }

    return CLIENT_OK;
}

// reads from a client and gives what it publishes to the workers
static void serve_client(Worker *worker, uint32_t i, PublishLines *published) {
    Connection *conn = &worker->conn;
    int master_fd = conn->fds[0].fd;
    ClientEvent event = handle_client(conn, i, published);

    conn->fds[i].revents = 0;

    while (event == CLIENT_PUBLISHED) {
        if (mailbox_publish(
                conn->worker, published->data + 4,
                message_name_length(published->data, published->length),
                published->data, published->length, published->count) < 0) {
            log_errno("mailbox_publish");
            worker->error = 1;
            return;
        }

        event = handle_input(conn, i, published);
    }

    if (event < 0) {
        remove_client(conn, i);

        if (worker_available(master_fd, &worker->master) < 0)
            worker->error = 1;
    }
}

// sends the blocks in our mailbox to our own subscribers
static void deliver(Worker *worker) {
    Block *block = mailbox_take(worker->conn.worker);
    size_t length = 0;

    if (block == NULL)
        return;

    while (block != NULL) {
#ifdef RELAY_TEST_FAULTS
        // only for tests: this message makes the worker fail
        if (block->length > 6 &&
            !memcmp(block->data + block->length - 7, "KILLME\n", 7))
            worker->error = 1;
#endif
        // the rest is only released if we failed
        if (!worker->error)
            broadcast(&worker->conn, block->topic, block->slot, block->sequence,
                      block->line_count, block->data, block->length);

        length += block->length;
        block = mailbox_release(worker->conn.worker, block);
    }

    mailbox_done(worker->conn.worker, length);
}

// worker thread entry point
static void *worker_main(void *arg) {
    // master allocates and prepares this, worker frees it.
    // the first poll entry is reserved for the master socket, master events are
    // processed before local client events.
    Worker *worker = arg;
    int master_fd = worker->conn.fds[0].fd;

    // what our own clients publish
    PublishLines published = {.data = worker->conn.output};

    while (!worker->error) {
        if (worker->master.out.is_starved &&
            flush_buffer(master_fd, &worker->master.out) < 0)
            break;

        // one block can fill a mailbox again, that is why they take turns.
        // when all of them continue together only the first one is ever read.
        while (worker->conn.paused_count > 0 && !worker->error &&
               !mailbox_is_full())
            serve_client(worker, resume_next_client(&worker->conn), &published);

        // must be after everything that publishes and just before waiting.
        // nobody wakes us up for the blocks that we left to ourselves.
        // it continues even when publishing is paused, so workers never wait
        // for each other.
        if (!worker->error)
            deliver(worker);

        if (worker->error)
            break;

        if (worker->conn.has_starved)
            retry_clients(&worker->conn);

        int is_starved =
            worker->conn.has_starved || worker->master.out.is_starved;

        if (watch(&worker->conn, 0,
                  worker->master.out.len > 0 && !worker->master.out.is_starved
                      ? POLLIN | POLLOUT
                      : POLLIN) < 0)
            break;

        int timeout_ms = is_starved ? STARVED_RETRY_MS : -1;

        // there can be space again after deliver, then continue without waiting
        if (worker->conn.paused_count > 0 &&
            !mailbox_wait_space(worker->conn.worker))
            timeout_ms = 0;

        int ready[READY_MAX];
        int ready_count = wait_clients(&worker->conn, ready, timeout_ms);

        if (ready_count < 0) {
            if (errno == EINTR)
                continue;

            log_errno("worker wait");
            break;
        }

        if ((worker->conn.fds[0].revents & POLLOUT) &&
            flush_buffer(master_fd, &worker->master.out) < 0)
            break;

        if (worker->conn.fds[0].revents & (POLLIN | POLLHUP | POLLERR)) {
            WorkerMessage *message = &worker->master.in;

            for (int n = 0; n < CHANNEL_READ_MAX && !worker->error; n++) {
                int received = receive_message(master_fd, &worker->master);

                if (received < 0)
                    worker->error = 1;
                if (received <= 0)
                    break;

                if (message->type == WORKER_STOP) {
                    worker->is_stopped = 1;
                    worker->error = 1;

                } else if (message->type == WORKER_ADD) {
                    if (worker->conn.count > config.max_clients) {
                        // Reservations in master prevent this; fail on a bad
                        // handoff.
                        socket_close(message->fd);
                        worker->error = 1;

                    } else if (add_client(&worker->conn, message->fd) < 0 &&
                               worker_available(master_fd, &worker->master) <
                                   0) {
                        worker->error = 1;
                    }
                }
            }

            if (worker->error)
                break;
        }

        for (int n = 0; n < ready_count; n++) {
            uint32_t i = get_index(&worker->conn, ready[n]);

            if ((worker->conn.fds[i].revents & POLLIN) &&
                worker->conn.clients[i].role != SUB &&
                mailbox_is_full()) {
                worker->conn.fds[i].revents &= (short)~POLLIN;
                if (pause_client(&worker->conn, i) < 0)
                    worker->conn.fds[i].revents = POLLERR;
            }

            serve_client(worker, i, &published);

            if (worker->error)
                break;
        }
    }

    // Tell master this worker has stopped, but leave reads open for cleanup.
    shutdown(master_fd, SHUT_WR);

    // before the loop, nobody can wake us up after this
    mailbox_close(worker->conn.worker);
    event_remove_wake(worker->wake);
    close_connection(&worker->conn);

    // master sends everything it has before closing its end, so every ADD
    // arrives here completely and worker is the only owner of those fds.
    set_blocking(master_fd, 1);

    while (!worker->is_stopped &&
           receive_message(master_fd, &worker->master) > 0) {
        if (worker->master.in.type == WORKER_ADD)
            socket_close(worker->master.in.fd);
        else if (worker->master.in.type == WORKER_STOP)
            worker->is_stopped = 1;
    }

    free(worker->master.out.data);
    socket_close(master_fd);
    free(worker);
    return NULL;
}

// connection stays in the listen queue when these happen, so poll reports the
// listener again immediately. retrying without waiting only burns cpu.
static inline int accept_should_wait(void) {
    return errno == EMFILE || errno == ENFILE || errno == ENOBUFS ||
           errno == ENOMEM;
}

// index is the place of worker in both arrays, topics know it with this number
static int start_worker(WorkerInfo *info, struct pollfd *pfd, uint32_t index) {
#ifdef RELAY_TEST_FAULTS
    // only for tests: some of the restarts fail
    static int calls = 0;

    calls++;
    if (RELAY_TEST_FAULTS > 1 && calls > 3 && calls % 4 != 0)
        return -1;
#endif

    int pair[2];
    Worker *worker = calloc(1, sizeof(*worker));

    if (worker == NULL)
        return -1;

    // creates a socket for communicating with sockets between master
    // and workers
    if (socket_pair(pair) < 0) {
        log_errno("socketpair");
        free(worker);
        return -1;
    }

    worker->conn.worker = index;

    // default is too small on macos, less than what prepare_socket asks for
    int size = 2 * (int)config.block_size;
    int is_ready = 1;

    for (int i = 0; i < 2; i++) {
        if (setsockopt(pair[i], SOL_SOCKET, SO_SNDBUF, &size, sizeof(size)) <
                0 ||
            setsockopt(pair[i], SOL_SOCKET, SO_RCVBUF, &size, sizeof(size)) <
                0) {
            log_errno("setsockopt");
            is_ready = 0;
        } else if (prepare_socket(pair[i]) < 0) {
            is_ready = 0;
        }
    }

    int err = -1;

    if (is_ready && open_connection(&worker->conn, pair[1]) == 0) {
        worker->wake = event_add_wake(worker->conn.loop);

        if (worker->wake < 0) {
            log_errno("event_add_wake");
        } else {
            mailbox_open(index, worker->wake);
            err = pthread_create(&info->thread, NULL, worker_main, worker);

            if (err != 0) {
                errno = err;
                log_errno("pthread_create");
                mailbox_close(index);
                event_remove_wake(worker->wake);
            }
        }

        if (err != 0)
            close_connection(&worker->conn);
    }

    if (err != 0) {
        free(worker);
        socket_close(pair[0]);
        socket_close(pair[1]);
        return -1;
    }

    info->running = 1;
    info->count = 0;
    info->channel = (Channel){0};
    pfd->fd = pair[0];
    pfd->revents = 0;

    return 0;
}

// works for both a healthy worker and one that already failed. its clients are
// disconnected and their subscriptions are removed by the worker itself.
static void stop_worker(WorkerInfo *info, struct pollfd *pfd) {
    // workers never block on a send and always read until we shut the channel
    // down, so it is safe to block here until the buffered ADDs are delivered.
    set_blocking(pfd->fd, 1);

    // worker waits for this. end of file is not enough: when both ends shut down
    // at the same time, macos sometimes does not wake up the blocked recv and
    // join would wait forever.
    send_control(pfd->fd, &info->channel, WORKER_STOP, -1);

    // something is left only if system has no memory, do not wait forever
    for (int n = 0; n < 100; n++) {
        if (flush_buffer(pfd->fd, &info->channel.out) < 0 ||
            info->channel.out.len == 0)
            break;

        poll(NULL, 0, STARVED_RETRY_MS);
    }

    // only if the message above could not be sent. SHUT_RDWR fails on macos if
    // worker already closed its own side.
    shutdown(pfd->fd, SHUT_WR);

    pthread_join(info->thread, NULL);
    socket_close(pfd->fd);
    free(info->channel.out.data);

    info->channel = (Channel){0};
    info->running = 0;
    info->count = 0;

    // poll ignores negative descriptors
    pfd->fd = -1;
    pfd->revents = 0;
}

// master owns connection assignment and capacity reservations.
// workers maintain their local poll count and notify master
// whenever an assigned connection is released.

static int serve_workers(Server *srv) {
    struct pollfd *fds = calloc((size_t)config.workers + 1, sizeof(*fds));
    WorkerInfo *workers = calloc(config.workers, sizeof(*workers));
    uint32_t count = 0;
    int accept_wait = 0;

    if (fds == NULL || workers == NULL)
        goto done;

    mailbox_init(&config);

    // all workers start here and their number never changes. count only grows
    // after a worker is really running, so done can clean a half finished start.
    while (count < config.workers) {
        if (start_worker(&workers[count], &fds[count], count) < 0)
            goto done;
        count++;
    }

    log_line("%u workers started", count);

    // fds[i] -> worker i
    // fds[count] -> server_fd
    fds[count].fd = srv->server_fd;

    while (1) {
        // failed workers are replaced here, not where the failure is noticed,
        // because there can be other events waiting in the same round.
        uint32_t running = 0;

        for (uint32_t i = 0; i < count; i++) {
            if (!workers[i].running &&
                start_worker(&workers[i], &fds[i], i) == 0)
                log_line("worker %u restarted", i);

            running += workers[i].running ? 1 : 0;
        }

        int is_starved = 0;

        for (uint32_t i = 0; i < count; i++) {
            OutBuffer *out = &workers[i].channel.out;

            fds[i].events = POLLIN;
            if (out->is_starved)
                is_starved = 1;
            else if (out->len > 0)
                fds[i].events |= POLLOUT;
        }

        // new clients wait in the listen queue if there is nobody to serve them
        fds[count].events = accept_wait || running == 0 ? 0 : POLLIN;

        int timeout_ms = accept_wait || running < count ? RETRY_MS : -1;

        if (is_starved)
            timeout_ms = STARVED_RETRY_MS;

        int ready = poll(fds, (nfds_t)count + 1, timeout_ms);

        if (ready < 0) {
            if (errno == EINTR)
                continue;

            log_errno("master poll");
            break;
        }

        accept_wait = 0;

        // Workers occupy [0, count); listener is last. Update capacity first.
        // This for loop justs communicates with workers, you can imagine our
        // stack as:
        // fd[0]-> worker 0
        // fd[1] -> worker 1
        // fd[n] -> server_fd -- thats listening outher world connections
        for (uint32_t i = 0; i < count; i++) {
            int failed = (fds[i].revents & POLLNVAL) != 0;

            if (((fds[i].revents & POLLOUT) ||
                 workers[i].channel.out.is_starved) &&
                flush_buffer(fds[i].fd, &workers[i].channel.out) < 0)
                failed = 1;

            int readable = fds[i].revents & (POLLIN | POLLHUP | POLLERR);

            for (int n = 0; readable && !failed && n < CHANNEL_READ_MAX; n++) {
                int received = receive_message(fds[i].fd, &workers[i].channel);

                if (received < 0)
                    failed = 1;
                if (received <= 0)
                    break;

                // just changing the info that we have about worker, do not
                // access a workers data itself
                if (workers[i].channel.in.type == WORKER_AVAILABLE)
                    workers[i].count--;
            }

            // one bad worker must not stop the others
            if (failed) {
                log_line("worker %u failed", i);
                stop_worker(&workers[i], &fds[i]);
            }
        }

        // cheks is there any problem with incoming request then gets its
        // fd and give it to a worker that available

        if (fds[count].revents & (POLLERR | POLLHUP | POLLNVAL))
            break;

        if (!(fds[count].revents & POLLIN))
            continue;

        // least loaded worker gets the connection, count means there is none
        uint32_t target = count;

        for (uint32_t i = 0; i < count; i++) {
            if (workers[i].running &&
                (target == count || workers[i].count < workers[target].count))
                target = i;
        }

        // all of them failed in this round, client can wait in the listen queue
        if (target == count)
            continue;

        struct sockaddr_in client_address = {0};
        socklen_t addrlen = sizeof(client_address);
        int new_socket = accept(srv->server_fd,
                                (struct sockaddr *)&client_address, &addrlen);

        if (new_socket < 0) {
            log_errno("accept");
            accept_wait = accept_should_wait();
            continue;
        }

        // if even that one is full then there is no space in the server
        if (workers[target].count >= config.max_clients) {
            socket_close(new_socket);
            continue;
        }

        // sends a incoming conections data to a worker via pairsocket
        if (send_control(fds[target].fd, &workers[target].channel, WORKER_ADD,
                         new_socket) < 0) {
            socket_close(new_socket);
            log_line("worker %u failed", target);
            stop_worker(&workers[target], &fds[target]);
            continue;
        }

        // updates workers data
        workers[target].count++;
    }

done:
    for (uint32_t i = 0; i < count; i++) {
        if (workers[i].running)
            stop_worker(&workers[i], &fds[i]);
    }

    free(workers);
    free(fds);
    return -1;
}

// listen and serve, completely stolen naming from golang
int server_las(Server *srv) {
    if (srv == NULL || srv->server_fd < 0)
        return -1;

    const char *problem = config_check(&srv->config);

    if (problem != NULL) {
        log_line("invalid config: %s", problem);
        return -1;
    }

    config = srv->config;
    publish_size = config.block_size - 64;

    struct sockaddr_in address = {0};

    address.sin_family = AF_INET;
    address.sin_addr.s_addr = INADDR_ANY;
    address.sin_port = htons((uint16_t)config.port);

    int err =
        bind(srv->server_fd, (struct sockaddr *)&address, sizeof(address));

    if (err < 0) {
        log_errno("bind");
        return -1;
    }

    // before listen, nobody can connect while history is not complete
    topic_init(&config);
    if (config.data != NULL && storage_open(&config) < 0)
        return -1;

    err = listen(srv->server_fd, SOMAXCONN);

    if (err < 0) {
        log_errno("listen");
        return -1;
    }

    printf("server listening on port %u \n", (unsigned)config.port);

    // accept must not block if the client leaves between poll and accept
    if (set_blocking(srv->server_fd, 0) < 0)
        return -1;

    // server with workers using this part
    if (config.workers > 0)
        return serve_workers(srv);

    srv->conn = calloc(1, sizeof(Connection));
    if (srv->conn == NULL)
        return -1;

    if (open_connection(srv->conn, srv->server_fd) < 0) {
        free(srv->conn);
        srv->conn = NULL;
        return -1;
    }

    // server without workers, same implementation in first commits
    // now i will say this part as depreceated but i am still using
    // here as a part of code cause i am planning to make a benchmark
    // over large connection limits with worker and without worker
    // i will define benchmark conditions later.
    int accept_wait = 0;
    PublishLines published = {.data = srv->conn->output};

    while (1) {
        if (srv->conn->has_starved)
            retry_clients(srv->conn);

        if (watch(srv->conn, 0, accept_wait ? 0 : POLLIN) < 0)
            return -1;

        int timeout_ms = accept_wait ? RETRY_MS : -1;

        if (srv->conn->has_starved)
            timeout_ms = STARVED_RETRY_MS;

        int ready[READY_MAX];
        int ready_count = wait_clients(srv->conn, ready, timeout_ms);

        if (ready_count < 0) {
            if (errno == EINTR)
                continue;

            log_errno("wait");
            return -1;
        }

        accept_wait = 0;

        if (srv->conn->fds[0].revents & (POLLERR | POLLHUP)) {
            log_line("listening socket error");
            return -1;
        }

        if (srv->conn->fds[0].revents & POLLIN) {
            struct sockaddr_in client_address = {0};
            socklen_t addrlen = sizeof(client_address);

            int new_socket = accept(
                srv->server_fd, (struct sockaddr *)&client_address, &addrlen);

            if (new_socket < 0) {
                log_errno("accept");
                accept_wait = accept_should_wait();

            } else if (srv->conn->count > config.max_clients) {
                socket_close(new_socket);

            } else {
                add_client(srv->conn, new_socket);
            }
        }

        for (int n = 0; n < ready_count; n++) {
            uint32_t i = get_index(srv->conn, ready[n]);
            ClientEvent event = handle_client(srv->conn, i, &published);

            srv->conn->fds[i].revents = 0;

            while (event == CLIENT_PUBLISHED) {
                Published result = topic_publish(
                    published.data + 4,
                    message_name_length(published.data, published.length),
                    published.data, published.length, published.count);

                broadcast(srv->conn, result.id, result.slot, result.sequence,
                          published.count, published.data, published.length);
                event = handle_input(srv->conn, i, &published);
            }

            if (event < 0) {
                remove_client(srv->conn, i);
            }
        }
    }
}

void server_close(Server *srv) {
    if (srv->conn != NULL) {
        close_connection(srv->conn);
        free(srv->conn);
        srv->conn = NULL;
    }

    storage_close();

    socket_close(srv->server_fd);
    srv->server_fd = -1;
}

Server make_server(const Config *given) {
    Server ret = {0};
    ret.server_fd = -1;
    ret.config = *given;

#ifdef SIGPIPE
    signal(SIGPIPE, SIG_IGN);
#endif

    int server_fd = socket(AF_INET, SOCK_STREAM, 0);

    if (server_fd < 0) {
        log_errno("socket");
        return ret;
    }

    int opt = 1;

#ifdef _WIN32
    // SO_REUSEADDR lets another program take the port there
    int option = SO_EXCLUSIVEADDRUSE;
#else
    int option = SO_REUSEADDR;
#endif

    int err = setsockopt(server_fd, SOL_SOCKET, option, &opt, sizeof(opt));

    if (err < 0) {
        log_errno("setsockopt");
        socket_close(server_fd);
        return ret;
    }

    ret.server_fd = server_fd;

    return ret;
}
