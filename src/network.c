#include "network.h"

#include <errno.h>
#include <netinet/in.h>
#include <signal.h>
#include <stdio.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

static int send_message(int fd, const char *message, size_t message_len) {
    size_t sent = 0;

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

static void remove_client(Server *srv, uint32_t i) {
    close(srv->fds[i].fd);

    srv->count--;

    srv->fds[i] = srv->fds[srv->count];
    srv->clients[i] = srv->clients[srv->count];
}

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
            if (errno == EINTR || errno == EAGAIN ||
                errno == EWOULDBLOCK) {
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

            while (index < (size_t)nr &&
                   buffer[index] != ' ' &&
                   buffer[index] != '\n' &&
                   buffer[index] != '\r' &&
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

            if (send_message(srv->fds[i].fd, message,
                             strlen(message)) < 0) {
                remove_client(srv, i);
                return -1;
            }

        } else if (srv->clients[i].role == PUB) {
            for (uint32_t j = 1; j < srv->count; j++) {
                if (srv->clients[j].topic == srv->clients[i].topic &&
                    srv->clients[j].role == SUB) {

                    if (send_message(srv->fds[j].fd, buffer,
                                     (size_t)nr) < 0) {
                        printf("subscriber send failed\n");
                    }
                }
            }

        } else if (srv->clients[i].role == SUB) {
            const char *message =
                "you cannot send anything when you are "
                "subscriber wait for data bitch\n";

            if (send_message(srv->fds[i].fd, message,
                             strlen(message)) < 0) {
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

// listen and serve, completely stolen naming
int server_las(Server *srv, uint16_t port) {
    if (srv == NULL || srv->server_fd < 0)
        return -1;

    struct sockaddr_in address = {0};

    address.sin_family = AF_INET;
    address.sin_addr.s_addr = INADDR_ANY;
    address.sin_port = htons(port);

    int err = bind(srv->server_fd,
                   (struct sockaddr *)&address,
                   sizeof(address));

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

    printf("server listening on port %u\n", (unsigned)port);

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
                srv->server_fd,
                (struct sockaddr *)&client_address,
                &addrlen
            );

            if (new_socket < 0) {
                perror("accept");

            } else if (srv->count >= POLL_SIZE) {
                close(new_socket);

            } else {
                uint32_t i = srv->count;

                srv->fds[i].fd = new_socket;
                srv->fds[i].events = POLLIN;
                srv->fds[i].revents = 0;

                srv->clients[i].role = UNDEFINED;
                srv->clients[i].topic = 0;

                srv->count++;

                const char *message = "polled and get request\n";

                if (send_message(new_socket, message,
                                 strlen(message)) < 0) {
                    remove_client(srv, i);
                }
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

    signal(SIGPIPE, SIG_IGN);

    int server_fd = socket(AF_INET, SOCK_STREAM, 0);

    if (server_fd < 0) {
        perror("socket");
        return ret;
    }

    int opt = 1;

    int err = setsockopt(
        server_fd,
        SOL_SOCKET,
        SO_REUSEADDR,
        &opt,
        sizeof(opt)
    );

    if (err < 0) {
        perror("setsockopt");
        close(server_fd);
        return ret;
    }

    ret.server_fd = server_fd;

    return ret;
}
