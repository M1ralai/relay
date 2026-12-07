#include "network.h"

// im curious about a master to workers communication problem, maybe there is
// more efficient way to send a published message to every worker? not sure
// what is that but there is im completely sure. I will find out that after
// implementing workers own structure.

// some parts of the implementation are unnecessarily long, but
// i don't want to introduce functions just to reduce line count.
// i prefer keeping the actual control flow visible and separating
// operations only when they have a distinct responsibility or
// need to be reused.
//
// small helper functions may be defined as static inline where
// it makes sense.

#include <errno.h>
#include <netinet/in.h>
#include <pthread.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

typedef enum {
    CLIENT_ERROR = -2,
    CLIENT_DISCONNECTED = -1,
    CLIENT_OK = 0,
    CLIENT_PUBLISHED = 1,
} ClientEvent;

typedef enum {
    WORKER_ADD,
    WORKER_AVAILABLE,
    WORKER_FULL,
    WORKER_PUBLISH,
} WorkerMessageType;

typedef struct {
    topic_id topic;
    size_t length;
    char data[1024];
} PublishMessage;

typedef struct {
    WorkerMessageType type;
    int fd;
    topic_id topic;
    size_t length;
    char data[1024];
} WorkerMessage;

typedef struct {
    pthread_t thread;
    uint32_t count;
} WorkerInfo;

static int send_message(int fd, const char *message, size_t message_len) {
    size_t sent = 0;

    // send doesn't guarantee sending whole message, do not forget that
    while (sent < message_len) {
        ssize_t ns = send(fd, message + sent, message_len - sent, 0);
        if (ns < 0) {
            if (errno == EINTR)
                continue;
            perror("send");
            return -1;
        }
        if (ns == 0)
            return -1;
        sent += (size_t)ns;
    }
    return 0;
}

static inline int worker_available(int master_fd) {
    WorkerMessage message = {.type = WORKER_AVAILABLE};

    return send_message(master_fd, (char *)&message, sizeof(message));
}

// socketpair uses SOCK_STREAM: one recv is not necessarily one whole message.
// this message protocol isusing for the communication between workers and
// master
static int receive_message(int fd, WorkerMessage *message) {
    size_t received = 0;

    while (received < sizeof(*message)) {
        ssize_t nr = recv(fd, (char *)message + received,
                          sizeof(*message) - received, 0);

        if (nr < 0) {
            if (errno == EINTR)
                continue;

            perror("worker recv");
            return -1;
        }

        if (nr == 0)
            return -1;

        received += (size_t)nr;
    }

    return 0;
}

static ClientEvent remove_client(Connection *con, uint32_t i) {
    close(con->fds[i].fd);

    con->count--;

    con->fds[i] = con->fds[con->count];
    con->clients[i] = con->clients[con->count];

    return CLIENT_DISCONNECTED;
}

// checks if the topic and subscription is okay for send
static void broadcast(Connection *conn, topic_id topic, const char *buffer,
                      size_t length) {
    for (uint32_t j = 1; j < conn->count; j++) {
        if (conn->clients[j].topic == topic && conn->clients[j].role == SUB) {

            if (send_message(conn->fds[j].fd, buffer, length) < 0) {
                printf("subscriber send failed\n");
            }
        }
    }
}

static ClientEvent handle_client(Connection *conn, uint32_t i,
                                 PublishMessage *published) {
    if (conn->fds[i].revents & (POLLERR | POLLNVAL)) {
        printf("client socket error occurred\n");
        return CLIENT_ERROR;
    }

    if (conn->fds[i].revents & POLLIN) {
        char buffer[1024];

        ssize_t nr = recv(conn->fds[i].fd, buffer, sizeof(buffer), 0);

        if (nr < 0) {
            if (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK)
                return CLIENT_OK;

            perror("recv");
            return CLIENT_ERROR;
        }

        if (nr == 0) {
            printf("client disconnected\n");
            return CLIENT_DISCONNECTED;
        }

        if (conn->clients[i].role == UNDEFINED) {
            size_t index = 0;

            while (index < (size_t)nr && buffer[index] != ' ' &&
                   buffer[index] != '\n' && buffer[index] != '\r' &&
                   buffer[index] != '\0') {
                index++;
            }

            char arg[index + 1];

            memcpy(arg, buffer, index);
            arg[index] = '\0';

            const char *message;

            if (!strcmp(arg, "PUB")) {
                conn->clients[i].role = PUB;
                conn->clients[i].topic = 0;

                message = "successfully been a publisher\n";

            } else if (!strcmp(arg, "SUB")) {
                conn->clients[i].role = SUB;
                conn->clients[i].topic = 0;

                message = "successfully been a subscriber\n";

            } else {
                message = "invalid role, expected PUB or SUB\n";
            }

            if (send_message(conn->fds[i].fd, message, strlen(message)) < 0)
                return CLIENT_ERROR;

        } else if (conn->clients[i].role == PUB) {

            published->topic = conn->clients[i].topic;
            published->length = (size_t)nr;

            memcpy(published->data, buffer, (size_t)nr);

            return CLIENT_PUBLISHED;

        } else if (conn->clients[i].role == SUB) {
            const char *message = "you cannot send anything when you are "
                                  "subscriber wait for data bitch\n";

            if (send_message(conn->fds[i].fd, message, strlen(message)) < 0)
                return CLIENT_ERROR;
        }

    } else if (conn->fds[i].revents & POLLHUP) {
        printf("client disconnected\n");
        return CLIENT_DISCONNECTED;
    }

    return CLIENT_OK;
}
static ClientEvent add_client(Connection *conn, int new_socket) {
    uint32_t i = conn->count;

    conn->fds[i].fd = new_socket;
    conn->fds[i].events = POLLIN;
    conn->fds[i].revents = 0;

    conn->clients[i].role = UNDEFINED;
    conn->clients[i].topic = 0;

    conn->count++;

    const char *message = "polled and get request\n";

    if (send_message(new_socket, message, strlen(message)) < 0) {
        remove_client(conn, i);
        return CLIENT_ERROR;
    }

    return CLIENT_OK;
}

// workers start with thsi function, so the worker is this function
// this implementation will be restructured after
static void *worker_main(void *arg) {
    int master_fd = *(int *)arg;
    free(arg);

    Worker worker = {0};
    // addding masters fd created with pairsocket to a listening pool as a first
    // element, master have a prority over a existing connnections
    worker.conn.count = 1;
    worker.conn.fds[0].fd = master_fd;
    worker.conn.fds[0].events = POLLIN;

    while (!worker.error) {
        int ready = poll(worker.conn.fds, (nfds_t)worker.conn.count, -1);

        if (ready < 0) {
            if (errno == EINTR)
                continue;

            perror("worker.conn.poll");
            break;
        }

        if (worker.conn.fds[0].revents & (POLLIN | POLLHUP | POLLERR)) {
            WorkerMessage message;

            if (receive_message(master_fd, &message) < 0)
                break;

            if (message.type == WORKER_ADD) {
                if (worker.conn.count >= POLL_SIZE) {
                    // Reservations in master prevent this; fail on a bad
                    // handoff.
                    close(message.fd);
                    break;
                }

                if (add_client(&worker.conn, message.fd) < 0) {
                    if (worker_available(master_fd) < 0) {
                        worker.error = 1;
                        break;
                    }
                }

                // returns a master that there is no space for that, is
                // there any checing for this message typr in master?
                // i am not sure.
                if (worker.conn.count == POLL_SIZE) {
                    WorkerMessage full = {0};
                    full.type = WORKER_FULL;

                    if (send_message(master_fd, (char *)&full, sizeof(full)) <
                        0)
                        break;
                }
            } else if (message.type == WORKER_PUBLISH) {
                // broadcast sends every worker a same message, this time its a
                // published message that came from  master
                broadcast(&worker.conn, message.topic, message.data,
                          message.length);
            }
        }

        if (worker.conn.fds[0].revents & POLLNVAL)
            break;

        for (uint32_t i = 1; i < worker.conn.count; i++) {
            PublishMessage msg;
            ClientEvent event = 0;
            if (worker.conn.fds[i].revents &&
                (event = handle_client(&worker.conn, i, &msg)) < 0) {
                remove_client(&worker.conn, i);
                i--;

                if (worker_available(master_fd) < 0) {
                    worker.error = 1;
                    break;
                }
            } else if (event == CLIENT_PUBLISHED) {

                WorkerMessage message = {.type = WORKER_PUBLISH,
                                         .topic = msg.topic,
                                         .length = msg.length};

                memcpy(message.data, msg.data, msg.length);

                if (send_message(master_fd, (char *)&message, sizeof(message)) <
                    0) {
                    worker.error = 1;
                    break;
                }
            }
        }
    }

    // Tell master this worker has stopped, but leave reads open for cleanup.
    shutdown(master_fd, SHUT_WR);

    for (uint32_t i = 1; i < worker.conn.count; i++)
        close(worker.conn.fds[i].fd);

    // A complete ADD transfers ownership. Close any ADDs still in the socket
    // before master closes its write end. An incomplete ADD remains master's.
    WorkerMessage message;

    while (receive_message(master_fd, &message) == 0) {
        if (message.type == WORKER_ADD)
            close(message.fd);
    }

    close(master_fd);
    return NULL;
}

// i'm curious about the capacity management between master and workers.
// both sides currently maintain their own connection counters, but
// the master should probably be the only authority for connection
// assignment. workers should only maintain their local poll count
// and notify the master when a connection is released.
//
// is there any real benefit to worker_full notifications or querying
// worker capacity through the internal communication protocol?
// i will reconsider this after separating worker and server structures.
static int serve_workers(Server *srv) {
    struct pollfd *fds = malloc(sizeof(*fds));
    WorkerInfo *workers = NULL;
    uint32_t count = 0;

    if (fds == NULL)
        return -1;

    fds[0].fd = srv->server_fd;
    fds[0].events = POLLIN;
    fds[0].revents = 0;

    while (1) {
        int ready = poll(fds, (nfds_t)count + 1, -1);

        if (ready < 0) {
            if (errno == EINTR)
                continue;

            perror("master poll");
            break;
        }

        // Workers occupy [0, count); listener is last. Update capacity first.
        // This for loop justs communicates with workers, you can imagine our
        // stack as:
        // fd[0]-> worker 0
        // fd[1] -> worker 1
        // fd[n] -> server_fd -- thats listening outher world connections
        for (uint32_t i = 0; i < count; i++) {
            if (fds[i].revents & (POLLIN | POLLHUP | POLLERR)) {
                WorkerMessage message;

                if (receive_message(fds[i].fd, &message) < 0)
                    goto done;

                if (message.type == WORKER_AVAILABLE) {
                    // just changing the info that we have about worker, do not
                    // access a workers data itself
                    workers[i].count--;
                } else if (message.type == WORKER_FULL) {
                    // count already includes every sent ADD, even in-flight
                    // ones.
                    fprintf(stderr, "worker %u full\n", i);
                } else if (message.type == WORKER_PUBLISH) {
                    for (uint32_t j = 0; j < count; j++) {
                        // fds are file descriptors of workers, sending same
                        // publish data for every worker and each one of them
                        // checks if they have a subsriber to them if its then
                        // sends data to them.
                        if (send_message(fds[j].fd, (char *)&message,
                                         sizeof(message)) < 0)
                            goto done;
                    }
                }
            }

            if (fds[i].revents & POLLNVAL)
                goto done;
        }

        // cheks is there any problem with incoming request then gets its
        // fd and give it to a worker that available

        if (fds[count].revents & (POLLERR | POLLHUP | POLLNVAL))
            break;

        if (!(fds[count].revents & POLLIN))
            continue;

        struct sockaddr_in client_address = {0};
        socklen_t addrlen = sizeof(client_address);
        int new_socket = accept(srv->server_fd,
                                (struct sockaddr *)&client_address, &addrlen);

        if (new_socket < 0) {
            perror("accept");
            continue;
        }

        uint32_t target = 0;

        // checks for the available worker
        while (target < count && workers[target].count >= POLL_SIZE - 1)
            target++;

        // if there is no available worker then creates one
        if (target == count) {
            struct pollfd *new_fds =
                realloc(fds, ((size_t)count + 2) * sizeof(*fds));

            if (new_fds == NULL) {
                close(new_socket);
                goto done;
            }

            fds = new_fds;
            WorkerInfo *new_workers =
                realloc(workers, ((size_t)count + 1) * sizeof(*workers));

            if (new_workers == NULL) {
                close(new_socket);
                goto done;
            }

            workers = new_workers;
            int pair[2];
            int *worker_fd = malloc(sizeof(*worker_fd));

            if (worker_fd == NULL) {
                close(new_socket);
                goto done;
            }

            // creates a socket for communicating with sockets between master
            // and workers
            if (socketpair(AF_UNIX, SOCK_STREAM, 0, pair) < 0) {
                free(worker_fd);
                close(new_socket);
                goto done;
            }

            *worker_fd = pair[1];
            int err = pthread_create(&workers[count].thread, NULL, worker_main,
                                     worker_fd);

            if (err != 0) {
                fprintf(stderr, "pthread_create: %s\n", strerror(err));
                free(worker_fd);
                close(pair[0]);
                close(pair[1]);
                close(new_socket);
                goto done;
            }

            // initialize worker and attaahes new workers fd to a listen
            // thats makes that
            // fds[i] -> worker i
            // fds[n] -> server_fd
            // then it becomes
            // fds[i] -> worker i
            // fds[n] -> server_fd
            workers[count].count = 0;
            fds[count + 1] = fds[count];
            fds[count].fd = pair[0];
            fds[count].events = POLLIN;
            fds[count].revents = 0;
            fprintf(stderr, "worker %u started\n", count);
            count++;
        }

        // sends a incoming conections data to a worker via pairsocket
        WorkerMessage message = {0};
        message.type = WORKER_ADD;
        message.fd = new_socket;

        if (send_message(fds[target].fd, (char *)&message, sizeof(message)) <
            0) {
            close(new_socket);
            goto done;
        }

        // updates workers data
        workers[target].count++;
    }

done:
    // Wake blocked channel I/O first, then join before freeing master records.
    for (uint32_t i = 0; i < count; i++)
        shutdown(fds[i].fd, SHUT_RDWR);

    for (uint32_t i = 0; i < count; i++) {
        pthread_join(workers[i].thread, NULL);
        close(fds[i].fd);
    }

    free(workers);
    free(fds);
    return -1;
}

// listen and serve, completely stolen naming from golang
int server_las(Server *srv, uint16_t port) {
    if (srv == NULL || srv->server_fd < 0)
        return -1;

    struct sockaddr_in address = {0};

    address.sin_family = AF_INET;
    address.sin_addr.s_addr = INADDR_ANY;
    address.sin_port = htons(port);

    int err =
        bind(srv->server_fd, (struct sockaddr *)&address, sizeof(address));

    if (err < 0) {
        perror("bind");
        return -1;
    }

    err = listen(srv->server_fd, SOMAXCONN);

    if (err < 0) {
        perror("listen");
        return -1;
    }

    printf("server listening on port %u \n", (unsigned)port);

    // server with workers using this part
    if (srv->use_workers)
        return serve_workers(srv);

    srv->conn = malloc(sizeof(Connection));
    if (srv->conn == NULL)
        return -1;

    srv->conn->fds[0].fd = srv->server_fd;
    srv->conn->fds[0].events = POLLIN;
    srv->conn->fds[0].revents = 0;
    srv->conn->count = 1;

    // server without workers, same implementation in first commits
    // now i will say this part as depreceated but i am still using
    // here as a part of code cause i am planning to make a benchmark
    // over large connection limits with worker and without worker
    // i will define benchmark conditions later.
    while (1) {
        int ready = poll(srv->conn->fds, (nfds_t)srv->conn->count, -1);

        if (ready < 0) {
            if (errno == EINTR)
                continue;

            perror("poll");
            return -1;
        }

        if (srv->conn->fds[0].revents & (POLLERR | POLLNVAL | POLLHUP)) {
            fprintf(stderr, "listening socket error\n");
            return -1;
        }

        if (srv->conn->fds[0].revents & POLLIN) {
            struct sockaddr_in client_address = {0};
            socklen_t addrlen = sizeof(client_address);

            int new_socket = accept(
                srv->server_fd, (struct sockaddr *)&client_address, &addrlen);

            if (new_socket < 0) {
                perror("accept");

            } else if (srv->conn->count >= POLL_SIZE) {
                close(new_socket);

            } else {
                add_client(srv->conn, new_socket);
            }
        }

        for (uint32_t i = 1; i < srv->conn->count; i++) {
            if (!srv->conn->fds[i].revents)
                continue;
            PublishMessage msg = {0};
            ClientEvent event;
            if ((event = handle_client(srv->conn, i, &msg)) < 0) {
                remove_client(srv->conn, i);
                i--;
            } else if(event == CLIENT_PUBLISHED) {
                broadcast(srv->conn, msg.topic, msg.data, msg.length);
            }
        }
    }
}

Server make_server(void) {
    Server ret = {0};
    ret.server_fd = -1;
    ret.master_fd = -1;

    signal(SIGPIPE, SIG_IGN);

    int server_fd = socket(AF_INET, SOCK_STREAM, 0);

    if (server_fd < 0) {
        perror("socket");
        return ret;
    }

    int opt = 1;

    int err =
        setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    if (err < 0) {
        perror("setsockopt");
        close(server_fd);
        return ret;
    }

    ret.server_fd = server_fd;

    return ret;
}
