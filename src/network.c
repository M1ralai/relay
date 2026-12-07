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
    WORKER_ADD,
    WORKER_AVAILABLE,
    WORKER_FULL,
    WORKER_PUBLISH,
} WorkerMessageType;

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

static void remove_client(Server *srv, uint32_t i) {
    close(srv->fds[i].fd);

    srv->count--;

    srv->fds[i] = srv->fds[srv->count];
    srv->clients[i] = srv->clients[srv->count];

    if (srv->master_fd >= 0) {
        WorkerMessage message = {0};
        message.type = WORKER_AVAILABLE;

        if (send_message(srv->master_fd, (char *)&message, sizeof(message)) < 0)
            srv->error = 1;
    }
}

// checks if the topic and subscription is okay for send
static void broadcast(Server *srv, topic_id topic, const char *buffer,
                      size_t length) {
    for (uint32_t j = 1; j < srv->count; j++) {
        if (srv->clients[j].topic == topic && srv->clients[j].role == SUB) {

            if (send_message(srv->fds[j].fd, buffer, length) < 0) {
                printf("subscriber send failed\n");
            }
        }
    }
}

// why there is taking a serer * and i? there is no abstraction so 
// using that as a serperate  function is useless in my mind ofc, if
// its used by non worker implementation too, thats the case of course
// TODO: firt of all seperate that function for workers too
static int handle_client(Server *srv, uint32_t i) {
    if (srv->fds[i].revents & (POLLERR | POLLNVAL)) {
        printf("client socket error occurred\n");
        remove_client(srv, i);
        return -1;
    }

    if (srv->fds[i].revents & POLLIN) {
        char buffer[1024];

        ssize_t nr = recv(srv->fds[i].fd, buffer, sizeof(buffer), 0);

        if (nr < 0) {
            if (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK) {
                return 0;
            }

            perror("recv");
            remove_client(srv, i);
            return -1;
        }

        if (nr == 0) {
            printf("client disconnected\n");
            remove_client(srv, i);
            return -1;
        }

        if (srv->clients[i].role == UNDEFINED) {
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
                srv->clients[i].role = PUB;
                srv->clients[i].topic = 0;

                message = "successfully been a publisher\n";
            } else if (!strcmp(arg, "SUB")) {
                srv->clients[i].role = SUB;
                srv->clients[i].topic = 0;

                message = "successfully been a subscriber\n";
            } else {
                message = "invalid role, expected PUB or SUB\n";
            }

            if (send_message(srv->fds[i].fd, message, strlen(message)) < 0) {
                remove_client(srv, i);
                return -1;
            }

        } else if (srv->clients[i].role == PUB) {
            if (srv->master_fd >= 0) {
                WorkerMessage message = {0};
                message.type = WORKER_PUBLISH;
                message.topic = srv->clients[i].topic;
                message.length = (size_t)nr;
                memcpy(message.data, buffer, (size_t)nr);

                if (send_message(srv->master_fd, (char *)&message,
                                 sizeof(message)) < 0)
                    srv->error = 1;
            } else {
                broadcast(srv, srv->clients[i].topic, buffer, (size_t)nr);
            }

        } else if (srv->clients[i].role == SUB) {
            const char *message = "you cannot send anything when you are "
                                  "subscriber wait for data bitch\n";

            if (send_message(srv->fds[i].fd, message, strlen(message)) < 0) {
                remove_client(srv, i);
                return -1;
            }
        }

    } else if (srv->fds[i].revents & POLLHUP) {
        printf("client disconnected\n");
        remove_client(srv, i);
        return -1;
    }

    return 0;
}

static void add_client(Server *srv, int new_socket) {
    uint32_t i = srv->count;

    srv->fds[i].fd = new_socket;
    srv->fds[i].events = POLLIN;
    srv->fds[i].revents = 0;

    srv->clients[i].role = UNDEFINED;
    srv->clients[i].topic = 0;

    srv->count++;

    const char *message = "polled and get request\n";

    if (send_message(new_socket, message, strlen(message)) < 0) {
        remove_client(srv, i);
    }
}

// workers start with thsi function, so the worker is this function
static void *worker_main(void *arg) {
    int master_fd = *(int *)arg;
    free(arg);

    // TODO: Change a Server struct using in this section to a new Worker struct
    Server worker = {0};
    worker.server_fd = -1;
    // addding masters fd created with pairsocket to a listening pool as a first
    // element, master have a prority over a existing connnections
    worker.master_fd = master_fd;
    worker.count = 1;
    worker.fds[0].fd = master_fd;
    worker.fds[0].events = POLLIN;

    while (!worker.error) {
        int ready = poll(worker.fds, (nfds_t)worker.count, -1);

        if (ready < 0) {
            if (errno == EINTR)
                continue;

            perror("worker poll");
            break;
        }

        if (worker.fds[0].revents & (POLLIN | POLLHUP | POLLERR)) {
            WorkerMessage message;

            if (receive_message(master_fd, &message) < 0)
                break;

            if (message.type == WORKER_ADD) {
                if (worker.count >= WORKER_POLL_SIZE) {
                    // Reservations in master prevent this; fail on a bad
                    // handoff.
                    close(message.fd);
                    break;
                }

                add_client(&worker, message.fd);

                // returns a master that there is no space for that, is 
                // there any checing for this message typr in master?
                // i am not sure.
                if (worker.count == WORKER_POLL_SIZE) {
                    WorkerMessage full = {0};
                    full.type = WORKER_FULL;

                    if (send_message(master_fd, (char *)&full, sizeof(full)) <
                        0)
                        break;
                }
            } else if (message.type == WORKER_PUBLISH) {
                // broadcast sends every worker a same message, this time its a 
                // published message that came from  master
                broadcast(&worker, message.topic, message.data, message.length);
            }
        }

        if (worker.fds[0].revents & POLLNVAL)
            break;

        for (uint32_t i = 1; i < worker.count; i++) {
            // after masters job this handles a client
            if (worker.fds[i].revents && handle_client(&worker, i) < 0)
                i--;
        }
    }

    // Tell master this worker has stopped, but leave reads open for cleanup.
    shutdown(master_fd, SHUT_WR);

    for (uint32_t i = 1; i < worker.count; i++)
        close(worker.fds[i].fd);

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
        while (target < count && workers[target].count >= WORKER_POLL_SIZE - 1)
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

            // creates a socket for communicating with sockets between master and 
            // workers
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

    srv->fds[0].fd = srv->server_fd;
    srv->fds[0].events = POLLIN;
    srv->fds[0].revents = 0;
    srv->count = 1;

    printf("server listening on port %u \n", (unsigned)port);
    
    // server with workers using this part
    if (srv->use_workers)
        return serve_workers(srv);

    // server without workers, same implementation in first commits
    // now i will say this part as depreceated but i am still using 
    // here as a part of code cause i am planning to make a benchmark
    // over large connection limits with worker and without worker
    // i will define benchmark conditions later.
    while (1) {
        int ready = poll(srv->fds, (nfds_t)srv->count, -1);

        if (ready < 0) {
            if (errno == EINTR)
                continue;

            perror("poll");
            return -1;
        }

        if (srv->fds[0].revents & (POLLERR | POLLNVAL | POLLHUP)) {
            fprintf(stderr, "listening socket error\n");
            return -1;
        }

        if (srv->fds[0].revents & POLLIN) {
            struct sockaddr_in client_address = {0};
            socklen_t addrlen = sizeof(client_address);

            int new_socket = accept(
                srv->server_fd, (struct sockaddr *)&client_address, &addrlen);

            if (new_socket < 0) {
                perror("accept");

            } else if (srv->count >= POLL_SIZE) {
                close(new_socket);

            } else {
                add_client(srv, new_socket);
            }
        }

        for (uint32_t i = 1; i < srv->count; i++) {
            if (!srv->fds[i].revents)
                continue;

            if (handle_client(srv, i) < 0)
                i--;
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
