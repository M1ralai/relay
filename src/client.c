#ifndef _DEFAULT_SOURCE
#define _DEFAULT_SOURCE
#endif

#include "client.h"

#include <errno.h>
#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

#ifdef MSG_NOSIGNAL
#define SEND_FLAGS MSG_NOSIGNAL
#else
#define SEND_FLAGS 0
#endif

#define INPUT_SIZE (64u * 1024)
// macos can take a part of the data and still return ENOBUFS, then nobody knows
// how much was sent. up to SO_SNDLOWAT it takes all or nothing.
#define SEND_SIZE (16 * 1024)
#define SEND_BUFFER (256 * 1024)
// "MSG ", a sequence number and spaces around a line that a publisher sent
#define LINE_MARGIN 64
// how long to wait for the server to close first, see close_politely
#define LINGER_MS 1000
#define NEVER INT64_MAX

ClientConfig client_config_default(void) {
    ClientConfig config = {
        .host = NULL,
        .port = 8080,
        .at_most_once = 0,
        .max_pending = 1024 * 1024,
        .timeout = 15000,
        .min_backoff = 100,
        .max_backoff = 5000,
    };

    return config;
}

static int64_t now_ms(void) {
    struct timespec time;

    clock_gettime(CLOCK_MONOTONIC, &time);
    return (int64_t)time.tv_sec * 1000 + time.tv_nsec / 1000000;
}

static void set_error(char *error, const char *what, const char *detail) {
    snprintf(error, RELAY_ERROR_SIZE, "%s%s%.200s", what,
             detail != NULL ? ": " : "", detail != NULL ? detail : "");
}

// --- waiting ---

// wakes up a thread that waits for a socket
typedef struct {
    int read_fd;
    int write_fd;
    int is_stopped;
} Waker;

static int waker_open(Waker *waker) {
    int fds[2];

    waker->is_stopped = 0;
    if (pipe(fds) < 0)
        return -1;

    for (int i = 0; i < 2; i++) {
        fcntl(fds[i], F_SETFD, FD_CLOEXEC);
        fcntl(fds[i], F_SETFL, O_NONBLOCK);
    }

    waker->read_fd = fds[0];
    waker->write_fd = fds[1];
    return 0;
}

static void waker_close(Waker *waker) {
    close(waker->read_fd);
    close(waker->write_fd);
}

static void wake(Waker *waker) {
    // if the pipe is full then it is already awake
    ssize_t written = write(waker->write_fd, "x", 1);

    (void)written;
}

static void stop(Waker *waker) {
    __atomic_store_n(&waker->is_stopped, 1, __ATOMIC_RELEASE);
    wake(waker);
}

static int is_stopped(const Waker *waker) {
    return __atomic_load_n(&waker->is_stopped, __ATOMIC_ACQUIRE);
}

// returns what is ready, 0 if it is woken up or deadline is reached, and
// RELAY_CLOSED if it is stopped. fd can be -1.
static int wait_for(int fd, short events, Waker *waker, int64_t deadline) {
    struct pollfd fds[2] = {
        {.fd = waker->read_fd, .events = POLLIN},
        {.fd = fd, .events = events},
    };
    int timeout = -1;

    if (deadline != NEVER) {
        int64_t left = deadline - now_ms();

        timeout = left < 0 ? 0 : left > 3600000 ? 3600000 : (int)left;
    }

    if (is_stopped(waker))
        return RELAY_CLOSED;

    int ready = poll(fds, 2, timeout);

    if (ready > 0 && fds[0].revents != 0) {
        char ignored[64];

        while (read(waker->read_fd, ignored, sizeof(ignored)) > 0)
            ;
    }

    if (is_stopped(waker))
        return RELAY_CLOSED;

    return ready > 0 ? fds[1].revents : 0;
}

// --- one connection ---

typedef struct {
    int fd;

    // what is received and not handled yet
    char *input;
    size_t start;
    size_t length;
    size_t capacity;

    // longest line that server accepts, '\n' included
    uint32_t line_size;
} Link;

static void link_close(Link *link) {
    if (link->fd >= 0)
        close(link->fd);
    free(link->input);
    link->fd = -1;
    link->input = NULL;
    link->length = 0;
}

static int lost(char *error) {
    set_error(error, "connection lost",
              errno != 0 ? strerror(errno) : "closed by the server");
    return RELAY_LOST;
}

// gives the next line without its '\n', valid until the next call. returns 1,
// or 0 if there is not a complete one.
static int take_line(Link *link, char **line, size_t *length) {
    char *begin = link->input + link->start;
    char *end = memchr(begin, '\n', link->length);

    if (end == NULL)
        return 0;

    *line = begin;
    *length = (size_t)(end - begin);
    link->start += *length + 1;
    link->length -= *length + 1;
    return 1;
}

// call it when there is no complete line left. never blocks.
static int fill_input(Link *link, char *error) {
    memmove(link->input, link->input + link->start, link->length);
    link->start = 0;

    if (link->length == link->capacity) {
        set_error(error, "server sent a line that is too long", NULL);
        return RELAY_REFUSED;
    }

    errno = 0;

    ssize_t received = recv(link->fd, link->input + link->length,
                            link->capacity - link->length, 0);

    if (received < 0 &&
        (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR))
        return RELAY_OK;
    if (received <= 0)
        return lost(error);

    link->length += (size_t)received;
    return RELAY_OK;
}

static int wait_line(Link *link, Waker *waker, int64_t deadline, char **line,
                     size_t *length, char *error) {
    while (!take_line(link, line, length)) {
        int ready = wait_for(link->fd, POLLIN, waker, deadline);

        if (ready < 0)
            return ready;

        if (ready > 0) {
            int err = fill_input(link, error);

            if (err != RELAY_OK)
                return err;
        } else if (now_ms() >= deadline) {
            set_error(error, "server does not answer", NULL);
            return RELAY_LOST;
        }
    }

    return RELAY_OK;
}

static int is_starting_with(const char *line, size_t length, const char *with) {
    size_t size = strlen(with);

    return length >= size && !memcmp(line, with, size);
}

// "+OK <text>" is given without the "+OK "
static int check_answer(const char **line, size_t *length, char *error) {
    if (is_starting_with(*line, *length, "+OK ")) {
        *line += 4;
        *length -= 4;
        return RELAY_OK;
    }

    char text[200];

    snprintf(text, sizeof(text), "%.*s",
             (int)(*length < sizeof(text) ? *length : sizeof(text) - 1), *line);
    set_error(error,
              is_starting_with(*line, *length, "-ERR ")
                  ? "refused by the server"
                  : "unexpected answer",
              text);
    return RELAY_REFUSED;
}

static int wait_answer(Link *link, Waker *waker, int64_t deadline, char *answer,
                       size_t answer_size, char *error) {
    char *line;
    size_t length;
    int err = wait_line(link, waker, deadline, &line, &length, error);

    if (err != RELAY_OK)
        return err;

    const char *text = line;

    err = check_answer(&text, &length, error);
    if (err == RELAY_OK)
        snprintf(answer, answer_size, "%.*s", (int)length, text);
    return err;
}

// only for the short commands
static int send_all(Link *link, Waker *waker, int64_t deadline,
                    const char *data, char *error) {
    size_t length = strlen(data);

    while (length > 0) {
        errno = 0;

        ssize_t sent = send(link->fd, data, length, SEND_FLAGS);

        if (sent > 0) {
            data += sent;
            length -= (size_t)sent;
            continue;
        }

        // a socket looks writable also when the system has no memory
        int is_starved = errno == ENOBUFS || errno == ENOMEM;

        if ((errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR &&
             !is_starved) ||
            now_ms() >= deadline)
            return lost(error);

        int64_t soon = now_ms() + 10;
        int ready = wait_for(is_starved ? -1 : link->fd, POLLOUT, waker,
                             is_starved && soon < deadline ? soon : deadline);

        if (ready < 0)
            return ready;
    }

    return RELAY_OK;
}

static int connect_address(const struct addrinfo *address, Waker *waker,
                           int64_t deadline, int *connected, char *error) {
    int fd = socket(address->ai_family, address->ai_socktype,
                    address->ai_protocol);
    int on = 1;

    if (fd < 0) {
        set_error(error, "socket", strerror(errno));
        return RELAY_LOST;
    }

    fcntl(fd, F_SETFD, FD_CLOEXEC);
    fcntl(fd, F_SETFL, O_NONBLOCK);
    // messages are already collected, waiting for more is only latency
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &on, sizeof(on));
#ifdef SO_NOSIGPIPE
    setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &on, sizeof(on));
#endif

#ifdef __APPLE__
    int low = SEND_SIZE;
    int buffer = SEND_BUFFER;

    if (setsockopt(fd, SOL_SOCKET, SO_SNDBUF, &buffer, sizeof(buffer)) < 0 ||
        setsockopt(fd, SOL_SOCKET, SO_SNDLOWAT, &low, sizeof(low)) < 0) {
        set_error(error, "setsockopt", strerror(errno));
        close(fd);
        return RELAY_LOST;
    }
#endif

    int result = RELAY_OK;
    int problem = 0;

    if (connect(fd, address->ai_addr, address->ai_addrlen) < 0) {
        problem = errno;

        while (problem == EINPROGRESS || problem == EINTR) {
            int ready = wait_for(fd, POLLOUT, waker, deadline);
            socklen_t size = sizeof(problem);

            if (ready < 0) {
                result = ready;
                break;
            }
            if (ready > 0)
                getsockopt(fd, SOL_SOCKET, SO_ERROR, &problem, &size);
            else if (now_ms() >= deadline)
                problem = ETIMEDOUT;
        }
    }

    if (result == RELAY_OK && problem != 0) {
        set_error(error, "connect", strerror(problem));
        result = RELAY_LOST;
    }

    if (result == RELAY_OK)
        *connected = fd;
    else
        close(fd);
    return result;
}

// connects and reads the greeting. link is closed on error.
static int link_open(Link *link, const ClientConfig *config, Waker *waker,
                     int64_t deadline, char *error) {
    struct addrinfo hints = {.ai_family = AF_UNSPEC,
                             .ai_socktype = SOCK_STREAM};
    struct addrinfo *addresses = NULL;
    char port[16];
    char greeting[128];

    *link = (Link){.fd = -1};
    snprintf(port, sizeof(port), "%u", config->port);

    int err = getaddrinfo(config->host != NULL ? config->host : "localhost",
                          port, &hints, &addresses);

    if (err != 0) {
        set_error(error, "address", gai_strerror(err));
        return RELAY_LOST;
    }

    int result = RELAY_LOST;

    for (struct addrinfo *a = addresses; a != NULL && result == RELAY_LOST;
         a = a->ai_next)
        result = connect_address(a, waker, deadline, &link->fd, error);

    freeaddrinfo(addresses);
    if (result != RELAY_OK)
        return result;

    link->capacity = INPUT_SIZE;
    link->input = malloc(link->capacity);
    if (link->input == NULL) {
        link_close(link);
        set_error(error, "no memory", NULL);
        return RELAY_LOST;
    }

    result = wait_answer(link, waker, deadline, greeting, sizeof(greeting),
                         error);

    if (result == RELAY_OK &&
        sscanf(greeting, "relay line=%u", &link->line_size) != 1) {
        set_error(error, "not a relay server, or it is too old", greeting);
        result = RELAY_REFUSED;
    }

    if (result == RELAY_OK && link->line_size + LINE_MARGIN > link->capacity) {
        size_t capacity = (size_t)link->line_size + LINE_MARGIN;
        char *grown = realloc(link->input, capacity);

        if (grown == NULL) {
            set_error(error, "no memory", NULL);
            result = RELAY_LOST;
        } else {
            link->input = grown;
            link->capacity = capacity;
        }
    }

    if (result != RELAY_OK)
        link_close(link);
    return result;
}

// the topic goes into a command, the server checks the rest
static int check_topic(const char *topic, char *error) {
    if (topic[0] == '\0' || strpbrk(topic, " \r\n") != NULL ||
        strlen(topic) > 1000) {
        set_error(error, "invalid topic", topic);
        return -1;
    }

    return 0;
}

static uint32_t next_backoff(const ClientConfig *config, uint32_t backoff) {
    if (backoff == 0)
        return config->min_backoff;
    return backoff > config->max_backoff / 2 ? config->max_backoff
                                             : backoff * 2;
}

// returns RELAY_CLOSED if it is stopped meanwhile
static int wait_backoff(Waker *waker, uint32_t backoff) {
    int64_t until = now_ms() + backoff;

    while (now_ms() < until) {
        if (wait_for(-1, 0, waker, until) < 0)
            return RELAY_CLOSED;
    }

    return RELAY_OK;
}

static char *copy_text(const char *text) {
    size_t size = strlen(text) + 1;
    char *copy = malloc(size);

    if (copy != NULL)
        memcpy(copy, text, size);
    return copy;
}

// --- publisher ---

typedef struct {
    char *data;
    size_t length;
    size_t capacity;
} Bytes;

typedef struct Batch {
    struct Batch *next;
    uint64_t token;
    // of the lines, without the SYNC at the end
    size_t size;
    size_t length;
    char *data;
} Batch;

struct RelayPublisher {
    ClientConfig config;
    char *host;
    char *topic;
    // "SEND <topic> "
    char *prefix;
    size_t prefix_length;

    Waker waker;
    pthread_t thread;

    pthread_mutex_t lock;
    // something below is changed
    pthread_cond_t changed;

    // lines that are not in a batch yet
    Bytes queue;
    // batches that are not finished, from old to new
    Batch *first;
    Batch *last;
    // next one to write to this connection, NULL if all of them are written
    Batch *unwritten;
    uint64_t token;
    // bytes since the beginning, the difference is what is pending
    uint64_t queued;
    uint64_t finished;
    uint32_t line_size;
    // thread sleeps until somebody wakes it up
    int is_idle;
    int is_closing;
    // RELAY_REFUSED or RELAY_CLOSED after the thread ended
    int result;
    char error[RELAY_ERROR_SIZE];

    // for write: a line without its end. taken before lock.
    pthread_mutex_t line_lock;
    Bytes line;

    pthread_mutex_t close_lock;
    int is_closed;
    int close_result;
};

static int append(Bytes *bytes, const char *data, size_t length) {
    size_t needed = bytes->length + length;

    if (needed > bytes->capacity) {
        size_t capacity = bytes->capacity ? bytes->capacity : 1024;

        while (capacity < needed)
            capacity *= 2;

        char *grown = realloc(bytes->data, capacity);

        if (grown == NULL)
            return -1;
        bytes->data = grown;
        bytes->capacity = capacity;
    }

    if (length > 0)
        memcpy(bytes->data + bytes->length, data, length);
    bytes->length = needed;
    return 0;
}

static int publisher_join(RelayPublisher *p, Link *link, char *error) {
    int64_t deadline = now_ms() + p->config.timeout;
    char command[1100];
    char answer[128];
    int result = link_open(link, &p->config, &p->waker, deadline, error);

    if (result != RELAY_OK)
        return result;

    snprintf(command, sizeof(command), "PUB %s\n", p->topic);
    result = send_all(link, &p->waker, deadline, command, error);
    if (result == RELAY_OK)
        result = wait_answer(link, &p->waker, deadline, answer, sizeof(answer),
                             error);

    if (result != RELAY_OK) {
        link_close(link);
        return result;
    }

    pthread_mutex_lock(&p->lock);
    p->line_size = link->line_size;
    pthread_mutex_unlock(&p->lock);
    return RELAY_OK;
}

// functions with _locked must be called while holding the lock

static void finish_first_locked(RelayPublisher *p) {
    Batch *batch = p->first;

    p->first = batch->next;
    if (p->first == NULL)
        p->last = NULL;
    p->finished += batch->size;
    free(batch->data);
    free(batch);
    pthread_cond_broadcast(&p->changed);
}

// everything in the queue becomes one batch, that is what makes it fast.
// returns -1 if there is no memory, then it stays in the queue.
static int make_batch_locked(RelayPublisher *p) {
    Batch *batch = calloc(1, sizeof(*batch));
    size_t size = p->queue.length;

    if (batch == NULL)
        return -1;

    if (!p->config.at_most_once) {
        char sync[32];
        int length = snprintf(sync, sizeof(sync), "SYNC %llu\n",
                              (unsigned long long)p->token + 1);

        if (append(&p->queue, sync, (size_t)length) < 0) {
            free(batch);
            return -1;
        }
        batch->token = ++p->token;
    }

    batch->size = size;
    batch->length = p->queue.length;
    batch->data = p->queue.data;
    p->queue = (Bytes){0};

    if (p->last != NULL)
        p->last->next = batch;
    else
        p->first = batch;
    p->last = batch;
    p->unwritten = batch;
    return 0;
}

static int handle_answers(RelayPublisher *p, Link *link, char *error) {
    char *line;
    size_t length;
    int result = fill_input(link, error);

    while (result == RELAY_OK && take_line(link, &line, &length)) {
        const char *text = line;

        result = check_answer(&text, &length, error);
        if (result != RELAY_OK)
            break;

        // '\n' is still there, so it stops
        uint64_t token = strtoull(text, NULL, 10);

        pthread_mutex_lock(&p->lock);
        while (p->first != NULL && p->first != p->unwritten &&
               p->first->token != 0 && p->first->token <= token)
            finish_first_locked(p);
        pthread_mutex_unlock(&p->lock);
    }

    return result;
}

// if we close first and there is something we did not read, then the system can
// throw away what the server did not read yet
static void close_politely(Link *link) {
    int64_t deadline = now_ms() + LINGER_MS;
    char ignored[4096];

    if (shutdown(link->fd, SHUT_WR) == 0) {
        struct pollfd fd = {.fd = link->fd, .events = POLLIN};

        while (now_ms() < deadline &&
               poll(&fd, 1, (int)(deadline - now_ms())) > 0 &&
               recv(link->fd, ignored, sizeof(ignored), 0) > 0)
            ;
    }

    link_close(link);
}

// uses one connection until it is lost or we are stopped
static int publisher_serve(RelayPublisher *p, Link *link, char *error) {
    size_t offset = 0;
    int64_t deadline = NEVER;

    while (1) {
        pthread_mutex_lock(&p->lock);

        if (p->unwritten == NULL && p->queue.length > 0 &&
            make_batch_locked(p) < 0) {
            pthread_mutex_unlock(&p->lock);
            set_error(error, "no memory", NULL);
            return RELAY_LOST;
        }

        // batches do not change after they are made, and only we remove them
        Batch *batch = p->unwritten;

        p->is_idle = batch == NULL;
        if (p->first == NULL)
            deadline = NEVER;
        else if (deadline == NEVER)
            deadline = now_ms() + p->config.timeout;

        pthread_mutex_unlock(&p->lock);

        int is_starved = 0;

        if (batch != NULL) {
            errno = 0;

            size_t left = batch->length - offset;
            ssize_t sent = send(link->fd, batch->data + offset,
                                left < SEND_SIZE ? left : SEND_SIZE,
                                SEND_FLAGS);

            if (sent > 0) {
                offset += (size_t)sent;
                deadline = now_ms() + p->config.timeout;
            } else if (errno == ENOBUFS || errno == ENOMEM) {
                is_starved = 1;
            } else if (errno != EAGAIN && errno != EWOULDBLOCK &&
                       errno != EINTR) {
                int result = lost(error);

                // the server can have a better reason
                if (handle_answers(p, link, error) == RELAY_REFUSED)
                    result = RELAY_REFUSED;
                return result;
            }

            if (offset == batch->length) {
                offset = 0;
                pthread_mutex_lock(&p->lock);
                p->unwritten = batch->next;
                if (p->config.at_most_once)
                    finish_first_locked(p);
                pthread_mutex_unlock(&p->lock);
                batch = NULL;
            }
        }

        // written all of it, look for more without waiting
        int64_t until = deadline;
        short events = POLLIN;

        if (batch != NULL && !is_starved)
            events |= POLLOUT;
        if (is_starved)
            until = now_ms() + 10;

        pthread_mutex_lock(&p->lock);
        if (batch == NULL && !p->is_idle)
            until = 0;
        pthread_mutex_unlock(&p->lock);

        int ready = wait_for(link->fd, events, &p->waker, until);

        if (ready < 0)
            return ready;

        if (ready & (POLLIN | POLLHUP | POLLERR)) {
            int result = handle_answers(p, link, error);

            if (result != RELAY_OK)
                return result;
            // it is alive
            if (deadline != NEVER)
                deadline = now_ms() + p->config.timeout;
        } else if (now_ms() >= deadline) {
            set_error(error, "server does not answer", NULL);
            return RELAY_LOST;
        }
    }
}

static void *publisher_main(void *arg) {
    RelayPublisher *p = ((void **)arg)[0];
    Link link = *(Link *)((void **)arg)[1];
    char error[RELAY_ERROR_SIZE] = "";

    free(((void **)arg)[1]);
    free(arg);

    int result = RELAY_OK;

    while (result == RELAY_OK) {
        result = publisher_serve(p, &link, error);

        if (result == RELAY_CLOSED)
            close_politely(&link);
        else
            link_close(&link);

        uint32_t backoff = 0;

        while (result == RELAY_LOST) {
            backoff = next_backoff(&p->config, backoff);
            result = wait_backoff(&p->waker, backoff);
            if (result == RELAY_OK)
                result = publisher_join(p, &link, error);
        }

        // start again from the first one that is not finished
        pthread_mutex_lock(&p->lock);
        if (p->config.at_most_once && p->first != NULL)
            finish_first_locked(p);
        p->unwritten = p->first;
        pthread_mutex_unlock(&p->lock);
    }

    pthread_mutex_lock(&p->lock);
    p->result = result;
    memcpy(p->error, error, sizeof(error));
    pthread_cond_broadcast(&p->changed);
    pthread_mutex_unlock(&p->lock);
    return NULL;
}

static int enqueue_locked(RelayPublisher *p, const char *start,
                          size_t start_length, const char *data,
                          size_t length) {
    size_t before = p->queue.length;

    if (append(&p->queue, p->prefix, p->prefix_length) < 0 ||
        append(&p->queue, start, start_length) < 0 ||
        append(&p->queue, data, length) < 0 || append(&p->queue, "\n", 1) < 0) {
        p->queue.length = before;
        return RELAY_NO_MEMORY;
    }

    p->queued += p->queue.length - before;
    if (p->is_idle) {
        p->is_idle = 0;
        wake(&p->waker);
    }
    return RELAY_OK;
}

// message is start and data together
static int send_parts(RelayPublisher *p, const char *start, size_t start_length,
                      const char *data, size_t length) {
    size_t size = p->prefix_length + start_length + length + 1;

    pthread_mutex_lock(&p->lock);

    int result = size > p->line_size ? RELAY_TOO_LONG : RELAY_OK;

    // one message is always accepted, also if it is bigger than the limit
    while (result == RELAY_OK) {
        uint64_t pending = p->queued - p->finished;

        if (p->result != RELAY_OK) {
            result = p->result;
        } else if (p->is_closing) {
            result = RELAY_CLOSED;
        } else if (pending == 0 || pending + size <= p->config.max_pending) {
            result = enqueue_locked(p, start, start_length, data, length);
            break;
        } else {
            pthread_cond_wait(&p->changed, &p->lock);
        }
    }

    pthread_mutex_unlock(&p->lock);
    return result;
}

int relay_pub_send(RelayPublisher *p, const char *data, size_t length) {
    if (length > 0 && memchr(data, '\n', length) != NULL)
        return RELAY_NEWLINE;

    return send_parts(p, NULL, 0, data, length);
}

int relay_pub_write(RelayPublisher *p, const char *data, size_t length) {
    int result = RELAY_OK;

    pthread_mutex_lock(&p->line_lock);

    while (result == RELAY_OK && length > 0) {
        const char *end = memchr(data, '\n', length);

        if (end == NULL)
            break;

        size_t size = (size_t)(end - data);

        result = send_parts(p, p->line.data, p->line.length, data, size);
        p->line.length = 0;
        data += size + 1;
        length -= size + 1;
    }

    if (result == RELAY_OK) {
        pthread_mutex_lock(&p->lock);
        if (p->result != RELAY_OK)
            result = p->result;
        else if (p->is_closing)
            result = RELAY_CLOSED;
        // it would never fit, do not collect it forever
        else if (p->prefix_length + p->line.length + length + 1 > p->line_size)
            result = RELAY_TOO_LONG;
        pthread_mutex_unlock(&p->lock);
    }

    if (result != RELAY_OK)
        p->line.length = 0;
    else if (length > 0 && append(&p->line, data, length) < 0)
        result = RELAY_NO_MEMORY;

    pthread_mutex_unlock(&p->line_lock);
    return result;
}

// deadline is NEVER or in now_ms
static int wait_finished(RelayPublisher *p, int64_t deadline) {
    int result = RELAY_OK;

    pthread_mutex_lock(&p->lock);

    uint64_t target = p->queued;

    while (p->finished < target && result == RELAY_OK) {
        if (p->result != RELAY_OK) {
            result = p->result;
        } else if (deadline == NEVER) {
            pthread_cond_wait(&p->changed, &p->lock);
        } else {
            int64_t left = deadline - now_ms();
            struct timespec time;

            if (left <= 0) {
                result = RELAY_TIMEOUT;
                break;
            }

            clock_gettime(CLOCK_REALTIME, &time);
            time.tv_sec += (time_t)(left / 1000);
            time.tv_nsec += (long)(left % 1000) * 1000000;
            if (time.tv_nsec >= 1000000000) {
                time.tv_sec++;
                time.tv_nsec -= 1000000000;
            }
            pthread_cond_timedwait(&p->changed, &p->lock, &time);
        }
    }

    pthread_mutex_unlock(&p->lock);
    return result;
}

int relay_pub_flush(RelayPublisher *p) {
    int result = RELAY_OK;

    pthread_mutex_lock(&p->line_lock);
    if (p->line.length > 0) {
        result = send_parts(p, p->line.data, p->line.length, NULL, 0);
        p->line.length = 0;
    }
    pthread_mutex_unlock(&p->line_lock);

    return result == RELAY_OK ? wait_finished(p, NEVER) : result;
}

int relay_pub_close(RelayPublisher *p) {
    pthread_mutex_lock(&p->close_lock);

    if (!p->is_closed) {
        int64_t deadline = now_ms() + p->config.timeout;
        int result = RELAY_OK;

        // the ones that wait for space leave, so line_lock is free soon
        pthread_mutex_lock(&p->lock);
        p->is_closing = 1;
        pthread_cond_broadcast(&p->changed);
        pthread_mutex_unlock(&p->lock);

        pthread_mutex_lock(&p->line_lock);
        pthread_mutex_lock(&p->lock);
        if (p->line.length > 0)
            result = enqueue_locked(p, NULL, 0, p->line.data, p->line.length);
        p->line.length = 0;
        pthread_mutex_unlock(&p->lock);
        pthread_mutex_unlock(&p->line_lock);

        int finished = wait_finished(p, deadline);

        stop(&p->waker);
        pthread_join(p->thread, NULL);
        p->close_result = finished != RELAY_OK ? finished : result;
        p->is_closed = 1;
    }

    int result = p->close_result;

    pthread_mutex_unlock(&p->close_lock);
    return result;
}

void relay_pub_error(RelayPublisher *p, char *error) {
    pthread_mutex_lock(&p->lock);
    memcpy(error, p->error, RELAY_ERROR_SIZE);
    pthread_mutex_unlock(&p->lock);
}

static void publisher_release(RelayPublisher *p) {
    while (p->first != NULL)
        finish_first_locked(p);

    waker_close(&p->waker);
    pthread_mutex_destroy(&p->lock);
    pthread_mutex_destroy(&p->line_lock);
    pthread_mutex_destroy(&p->close_lock);
    pthread_cond_destroy(&p->changed);
    free(p->queue.data);
    free(p->line.data);
    free(p->host);
    free(p->topic);
    free(p->prefix);
    free(p);
}

void relay_pub_free(RelayPublisher *p) {
    if (p == NULL)
        return;

    relay_pub_close(p);
    publisher_release(p);
}

RelayPublisher *relay_pub_open(const ClientConfig *config, const char *topic,
                               char *error) {
    error[0] = '\0';
    if (check_topic(topic, error) < 0)
        return NULL;

    RelayPublisher *p = calloc(1, sizeof(*p));
    void **arg = malloc(2 * sizeof(*arg));
    Link *link = malloc(sizeof(*link));

    if (p == NULL || arg == NULL || link == NULL || waker_open(&p->waker) < 0) {
        set_error(error, "publisher", strerror(errno));
        free(p);
        free(arg);
        free(link);
        return NULL;
    }

    pthread_mutex_init(&p->lock, NULL);
    pthread_mutex_init(&p->line_lock, NULL);
    pthread_mutex_init(&p->close_lock, NULL);
    pthread_cond_init(&p->changed, NULL);

    p->config = *config;
    p->host = copy_text(config->host != NULL ? config->host : "localhost");
    p->config.host = p->host;
    p->topic = copy_text(topic);
    p->prefix_length = strlen(topic) + 6;
    p->prefix = malloc(p->prefix_length + 1);
    link->fd = -1;
    link->input = NULL;

    int is_ready = 0;

    if (p->host == NULL || p->topic == NULL || p->prefix == NULL) {
        set_error(error, "no memory", NULL);
    } else {
        snprintf(p->prefix, p->prefix_length + 1, "SEND %s ", topic);
        is_ready = publisher_join(p, link, error) == RELAY_OK;
    }

    if (is_ready) {
        arg[0] = p;
        arg[1] = link;
        if (pthread_create(&p->thread, NULL, publisher_main, arg) == 0)
            return p;
        set_error(error, "thread could not be started", NULL);
        link_close(link);
    }

    free(arg);
    free(link);
    publisher_release(p);
    return NULL;
}

// --- subscriber ---

struct RelaySubscriber {
    ClientConfig config;
    char *host;
    char *filter;

    Waker waker;
    // fd is -1 while there is no connection
    Link link;
    uint32_t backoff;

    // where to continue
    uint64_t position;
    int has_gap;

    char error[RELAY_ERROR_SIZE];
};

static int subscriber_join(RelaySubscriber *s) {
    int64_t deadline = now_ms() + s->config.timeout;
    char command[1100];
    char answer[128];
    char state[16] = "";
    unsigned long long joined = 0;
    int result =
        link_open(&s->link, &s->config, &s->waker, deadline, s->error);

    if (result != RELAY_OK)
        return result;

    // history comes before the answer of SYNC. only then everything up to
    // joined is received, also if the last message is much older.
    result = send_all(&s->link, &s->waker, deadline, "SEQ\n", s->error);
    if (result == RELAY_OK)
        result = wait_answer(&s->link, &s->waker, deadline, answer,
                             sizeof(answer), s->error);

    if (result == RELAY_OK) {
        snprintf(command, sizeof(command), "SUB %s FROM %llu\n", s->filter,
                 (unsigned long long)s->position);
        result = send_all(&s->link, &s->waker, deadline, command, s->error);
    }
    if (result == RELAY_OK)
        result = wait_answer(&s->link, &s->waker, deadline, answer,
                             sizeof(answer), s->error);

    if (result == RELAY_OK && sscanf(answer, "%llu %15s", &joined, state) != 2) {
        set_error(s->error, "unexpected answer", answer);
        result = RELAY_REFUSED;
    }

    if (result == RELAY_OK) {
        if (strcmp(state, "complete") != 0)
            s->has_gap = 1;
        snprintf(command, sizeof(command), "SYNC %llu\n", joined);
        result = send_all(&s->link, &s->waker, deadline, command, s->error);
    }

    if (result != RELAY_OK)
        link_close(&s->link);
    return result;
}

// returns 1 for a message
static int parse_message(RelaySubscriber *s, char *line, size_t length,
                         RelayMessage *message) {
    if (!is_starting_with(line, length, "MSG ")) {
        const char *text = line;
        int result = check_answer(&text, &length, s->error);

        if (result != RELAY_OK)
            return result;

        // answers of SYNC: "ping" is 0. '\n' is still there, so it stops
        uint64_t joined = strtoull(text, NULL, 10);

        if (joined > s->position)
            s->position = joined;
        return 0;
    }

    char *end = line + length;
    char *topic = NULL;
    uint64_t sequence = strtoull(line + 4, &topic, 10);
    char *data = topic < end ? memchr(topic + 1, ' ', (size_t)(end - topic) - 1)
                             : NULL;

    if (sequence == 0 || data == NULL) {
        set_error(s->error, "unexpected message", NULL);
        return RELAY_REFUSED;
    }

    message->topic = topic + 1;
    message->topic_length = (size_t)(data - topic) - 1;
    message->data = data + 1;
    message->length = (size_t)(end - data) - 1;
    message->sequence = sequence;
    message->has_gap = s->has_gap;
    s->has_gap = 0;
    s->position = sequence;
    return 1;
}

// waits until something comes. silence is not an error by itself, so it asks.
static int wait_input(RelaySubscriber *s) {
    int64_t deadline = now_ms() + s->config.timeout;
    int64_t interval = s->config.timeout / 3 + 1;
    int64_t ping = now_ms() + interval;

    while (1) {
        int ready = wait_for(s->link.fd, POLLIN, &s->waker,
                             ping < deadline ? ping : deadline);

        if (ready < 0)
            return ready;
        if (ready > 0)
            return fill_input(&s->link, s->error);

        if (now_ms() >= deadline) {
            set_error(s->error, "server does not answer", NULL);
            return RELAY_LOST;
        }
        if (now_ms() >= ping) {
            int result =
                send_all(&s->link, &s->waker, deadline, "SYNC ping\n", s->error);

            if (result != RELAY_OK)
                return result;
            ping += interval;
        }
    }
}

int relay_sub_receive(RelaySubscriber *s, RelayMessage *message) {
    while (!is_stopped(&s->waker)) {
        char *line;
        size_t length;
        int result = RELAY_OK;

        if (s->link.fd < 0) {
            s->backoff = next_backoff(&s->config, s->backoff);
            result = wait_backoff(&s->waker, s->backoff);
            if (result == RELAY_OK)
                result = subscriber_join(s);
            if (result == RELAY_OK)
                s->backoff = 0;
        } else if (take_line(&s->link, &line, &length)) {
            result = parse_message(s, line, length, message);
            if (result > 0)
                return RELAY_OK;
        } else {
            result = wait_input(s);
        }

        if (result == RELAY_LOST)
            link_close(&s->link);
        else if (result < 0)
            return result;
    }

    return RELAY_CLOSED;
}

const char *relay_sub_error(const RelaySubscriber *s) { return s->error; }

void relay_sub_close(RelaySubscriber *s) { stop(&s->waker); }

void relay_sub_free(RelaySubscriber *s) {
    if (s == NULL)
        return;

    link_close(&s->link);
    waker_close(&s->waker);
    free(s->host);
    free(s->filter);
    free(s);
}

RelaySubscriber *relay_sub_open(const ClientConfig *config, const char *filter,
                                uint64_t after, char *error) {
    error[0] = '\0';
    if (check_topic(filter, error) < 0)
        return NULL;

    RelaySubscriber *s = calloc(1, sizeof(*s));

    if (s == NULL || waker_open(&s->waker) < 0) {
        set_error(error, "subscriber", strerror(errno));
        free(s);
        return NULL;
    }

    s->config = *config;
    s->host = copy_text(config->host != NULL ? config->host : "localhost");
    s->config.host = s->host;
    s->filter = copy_text(filter);
    s->position = after;
    s->link.fd = -1;

    if (s->host == NULL || s->filter == NULL)
        set_error(s->error, "no memory", NULL);
    else if (subscriber_join(s) == RELAY_OK)
        return s;

    memcpy(error, s->error, RELAY_ERROR_SIZE);
    relay_sub_free(s);
    return NULL;
}
