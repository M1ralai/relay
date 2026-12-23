// load generator for bench.py: many publishers, subscribers and topics.
//
// usage: bench port publishers subscribers topics message_size seconds
// prints: received messages per second
//
// topics are shared equally. with more clients than topics, client i has topic
// i % topics. with less, topic i belongs to client i % clients, so one client
// has more than one topic. publishers with more than one topic change the topic
// in every message.
//
// publishers stop while a subscriber of their topics is more than WINDOW bytes
// behind, so nobody is dropped. at the end everything that was published has to
// arrive, otherwise it fails.

#define _DEFAULT_SOURCE

#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <poll.h>
#include <pthread.h>
#include <signal.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

// writers and readers together. it does not change with the worker count
#define THREADS 4
#define WINDOW (256 * 1024)
#define BLOCK (16 * 1024)
// all publishers can send one block after the last window check. this must stay
// under CLIENT_OUT_MAX of the server.
#define BLOCKS_TOTAL (2 * 1024 * 1024)
#define WARMUP 0.2
#define DRAIN_SECONDS 10

typedef struct {
    int fd;
    char *block;
    size_t length;
    // how much of the block is sent, 0 is between two blocks
    size_t offset;
    // bytes that subscribers get from one block, for each topic
    long per_topic;
} Publisher;

typedef struct {
    pthread_t thread;
    int first;
    int end;
} Part;

static int port;
static int publisher_count;
static int subscriber_count;
static int topic_count;
static int size;

static Publisher *publishers;
static int *subscribers;
static _Atomic long *received; // by subscriber
static _Atomic long *expected; // by topic
static _Atomic int stop_writers;
static _Atomic int stop_readers;
static _Atomic int failed;

static double now(void) {
    struct timespec time;

    clock_gettime(CLOCK_MONOTONIC, &time);
    return (double)time.tv_sec + (double)time.tv_nsec / 1e9;
}

static void *allocate(size_t count, size_t item) {
    void *data = calloc(count, item);

    if (data == NULL) {
        perror("calloc");
        exit(1);
    }
    return data;
}

// topics of a client are: first, first + step, first + 2 * step...
static int first_topic(int client) { return client % topic_count; }

static int topic_step(int clients) {
    return clients < topic_count ? clients : topic_count;
}

static void read_line(int fd, char expected_first) {
    char c = 0;
    char first = 0;

    while (c != '\n') {
        if (recv(fd, &c, 1, 0) != 1) {
            fprintf(stderr, "server closed the connection\n");
            exit(1);
        }
        if (first == 0)
            first = c;
    }

    if (expected_first != 0 && first != expected_first) {
        fprintf(stderr, "server rejected a command\n");
        exit(1);
    }
}

static int join(const char *role, int client, int clients) {
    struct sockaddr_in address = {0};

    address.sin_family = AF_INET;
    address.sin_port = htons((unsigned short)port);
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);

    int fd = socket(AF_INET, SOCK_STREAM, 0);

    // close with a reset, otherwise repeated runs use up the local ports
    struct linger linger = {1, 0};
    setsockopt(fd, SOL_SOCKET, SO_LINGER, &linger, sizeof(linger));

    if (connect(fd, (struct sockaddr *)&address, sizeof(address)) < 0) {
        perror("connect");
        exit(1);
    }

    read_line(fd, 0);

    for (int t = first_topic(client); t < topic_count;
         t += topic_step(clients)) {
        char command[32];
        int length = snprintf(command, sizeof(command), "%s t%04d\n", role, t);

        send(fd, command, (size_t)length, 0);
        read_line(fd, '+');
    }
    return fd;
}

static void open_publisher(int index) {
    Publisher *publisher = &publishers[index];
    int first = first_topic(index);
    int step = topic_step(publisher_count);
    int topics = (topic_count - first + step - 1) / step;
    int limit = BLOCKS_TOTAL / publisher_count;
    int lines = (limit < BLOCK ? limit : BLOCK) / size;

    // every topic has the same number of lines in a block
    lines = lines < topics ? topics : lines / topics * topics;

    // "SEND t0000 xx\n" is sent, "MSG t0000 xx\n" is received
    size_t line_size = (size_t)size + 1;

    publisher->length = (size_t)lines * line_size;
    publisher->per_topic = (long)(lines / topics) * size;
    publisher->block = allocate(publisher->length, 1);
    memset(publisher->block, 'x', publisher->length);

    for (int i = 0; i < lines; i++) {
        char start[32];
        char *line = publisher->block + (size_t)i * line_size;
        int length = snprintf(start, sizeof(start), "SEND t%04d ",
                              first + i % topics * step);

        memcpy(line, start, (size_t)length);
        line[line_size - 1] = '\n';
    }

    publisher->fd = join("PUB", index, publisher_count);
    fcntl(publisher->fd, F_SETFL, O_NONBLOCK);

#ifdef __APPLE__
    // a send up to this size takes all or nothing, so it is safe to try again
    // after ENOBUFS. see BLOCK_MAX in network.c
    // a smaller buffer makes this program the bottleneck with one publisher
    int buffer = 16 * BLOCK;
    int low = BLOCK;

    if (setsockopt(publisher->fd, SOL_SOCKET, SO_SNDBUF, &buffer,
                   sizeof(buffer)) < 0 ||
        setsockopt(publisher->fd, SOL_SOCKET, SO_SNDLOWAT, &low, sizeof(low)) <
            0) {
        perror("setsockopt");
        exit(1);
    }
#endif
}

static long subscriber_expected(int index) {
    long total = 0;

    for (int t = first_topic(index); t < topic_count;
         t += topic_step(subscriber_count))
        total += expected[t];
    return total;
}

// is_full is 1 for the topics with a subscriber that is too far behind
static void check_window(char *is_full) {
    memset(is_full, 0, (size_t)topic_count);

    for (int i = 0; i < subscriber_count; i++) {
        if (subscriber_expected(i) - received[i] <= WINDOW)
            continue;
        for (int t = first_topic(i); t < topic_count;
             t += topic_step(subscriber_count))
            is_full[t] = 1;
    }
}

static int can_start(int index, const char *is_full) {
    for (int t = first_topic(index); t < topic_count;
         t += topic_step(publisher_count)) {
        if (is_full[t])
            return 0;
    }
    return 1;
}

static void *write_messages(void *arg) {
    Part *part = arg;
    char *is_full = allocate((size_t)topic_count, 1);

    while (!failed) {
        int is_stopping = stop_writers;
        int is_unfinished = 0;
        int progress = 0;

        check_window(is_full);

        for (int i = part->first; i < part->end; i++) {
            Publisher *publisher = &publishers[i];

            if (publisher->offset == 0) {
                if (is_stopping || !can_start(i, is_full))
                    continue;

                for (int t = first_topic(i); t < topic_count;
                     t += topic_step(publisher_count))
                    expected[t] += publisher->per_topic;
            }

            size_t left = publisher->length - publisher->offset;
            ssize_t sent =
                send(publisher->fd, publisher->block + publisher->offset,
                     left < BLOCK ? left : BLOCK, 0);

            if (sent > 0) {
                progress = 1;
                publisher->offset += (size_t)sent;
            } else if (errno != EAGAIN && errno != ENOBUFS && errno != EINTR) {
                failed = 1;
                break;
            } else if (publisher->offset == 0) {
                // nothing was sent, this block has not started
                for (int t = first_topic(i); t < topic_count;
                     t += topic_step(publisher_count))
                    expected[t] -= publisher->per_topic;
            }

            if (publisher->offset == publisher->length)
                publisher->offset = 0;
            if (publisher->offset != 0)
                is_unfinished = 1;
        }

        if (is_stopping && !is_unfinished)
            break;
        if (!progress)
            usleep(20);
    }

    free(is_full);
    return NULL;
}

static void *read_messages(void *arg) {
    Part *part = arg;
    int mine = part->end - part->first;
    struct pollfd *polled = allocate((size_t)mine, sizeof(*polled));
    char *buffer = allocate(1 << 18, 1);

    for (int i = 0; i < mine; i++) {
        polled[i].fd = subscribers[part->first + i];
        polled[i].events = POLLIN;
    }

    while (!stop_readers) {
        if (poll(polled, (nfds_t)mine, 50) <= 0)
            continue;

        for (int i = 0; i < mine; i++) {
            if (!polled[i].revents)
                continue;

            ssize_t length = recv(polled[i].fd, buffer, 1 << 18, 0);

            if (length <= 0) {
                failed = 1;
                polled[i].fd = -1;
            } else {
                received[part->first + i] += length;
            }
        }
    }

    free(polled);
    free(buffer);
    return NULL;
}

static void start_threads(Part *parts, int threads, int items,
                          void *(*run)(void *)) {
    for (int i = 0; i < threads; i++) {
        parts[i].first = items * i / threads;
        parts[i].end = items * (i + 1) / threads;

        if (pthread_create(&parts[i].thread, NULL, run, &parts[i]) != 0) {
            fprintf(stderr, "thread could not be created\n");
            exit(1);
        }
    }
}

static long total_received(void) {
    long total = 0;

    for (int i = 0; i < subscriber_count; i++)
        total += received[i];
    return total;
}

static int is_drained(void) {
    for (int i = 0; i < subscriber_count; i++) {
        if (received[i] != subscriber_expected(i))
            return 0;
    }
    return 1;
}

int main(int argc, char **argv) {
    if (argc != 7) {
        fprintf(stderr,
                "usage: %s port publishers subscribers topics message_size "
                "seconds\n",
                argv[0]);
        return 1;
    }

    port = atoi(argv[1]);
    publisher_count = atoi(argv[2]);
    subscriber_count = atoi(argv[3]);
    topic_count = atoi(argv[4]);
    size = atoi(argv[5]);
    double seconds = atof(argv[6]);

    if (publisher_count < 1 || subscriber_count < 1 || topic_count < 1 ||
        topic_count > 10000 || size < 16 || size > 1000 || seconds <= 0) {
        fprintf(stderr, "invalid argument\n");
        return 1;
    }

    signal(SIGPIPE, SIG_IGN);

    publishers = allocate((size_t)publisher_count, sizeof(*publishers));
    subscribers = allocate((size_t)subscriber_count, sizeof(*subscribers));
    received = allocate((size_t)subscriber_count, sizeof(*received));
    expected = allocate((size_t)topic_count, sizeof(*expected));

    for (int i = 0; i < subscriber_count; i++)
        subscribers[i] = join("SUB", i, subscriber_count);
    for (int i = 0; i < publisher_count; i++)
        open_publisher(i);

    Part writers[THREADS];
    Part readers[THREADS];
    int writer_count = publisher_count < 2 ? 1 : 2;
    int reader_count = THREADS - writer_count;

    if (reader_count > subscriber_count)
        reader_count = subscriber_count;

    start_threads(readers, reader_count, subscriber_count, read_messages);
    start_threads(writers, writer_count, publisher_count, write_messages);

    usleep((useconds_t)(WARMUP * 1e6));

    double start = now();
    long before = total_received();

    while (now() - start < seconds && !failed)
        usleep(10000);

    long total = total_received() - before;
    double elapsed = now() - start;

    stop_writers = 1;
    for (int i = 0; i < writer_count; i++)
        pthread_join(writers[i].thread, NULL);

    double deadline = now() + DRAIN_SECONDS;

    while (!failed && !is_drained() && now() < deadline)
        usleep(1000);

    int is_complete = is_drained();

    stop_readers = 1;
    for (int i = 0; i < reader_count; i++)
        pthread_join(readers[i].thread, NULL);

    if (failed) {
        fprintf(stderr, "a client was disconnected\n");
        return 1;
    }
    if (!is_complete) {
        fprintf(stderr, "some messages did not arrive\n");
        return 1;
    }

    printf("%.0f\n", (double)total / size / elapsed);
    return 0;
}
