#include <errno.h>
#include <netinet/in.h>
#include <poll.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

#define POLL_SIZE 1024

typedef uint32_t topic_id;

typedef enum {
    UNDEFINED = 0,
    PUB = 1,
    SUB = 2,
} ClientRole;

typedef struct {
    struct pollfd *fd;

    topic_id topic;
    ClientRole role;
} Client;

Client clients[POLL_SIZE];
struct pollfd fds[POLL_SIZE];
uint32_t count;

int send_message(int fd, const char *message, size_t message_len) {
    size_t sent = 0;
    while (sent < message_len) {
        ssize_t ns = send(fd, message + sent, message_len - sent, 0);
        if (ns < 0) {
            if (errno == EINTR)
                continue;
            perror("send");
            break;
        }
        if (ns == 0)
            break;
        sent += (size_t)ns;
    }
    if (sent != message_len) {
        return -1;
    }
    return 0;
}

void remove_client(uint32_t i) {
    close(clients[i].fd->fd);

    count--;

    fds[i] = fds[count];
    clients[i] = clients[count];

    clients[i].fd = &fds[i];
}

int handle_client(uint32_t i) {
    if (fds[i].revents & (POLLERR | POLLNVAL)) {
        printf("client socket error occurred\n");
        remove_client(i);
        return -1;
    }

    if (fds[i].revents & POLLIN) {
        char buffer[1024];

        ssize_t nr = recv(fds[i].fd, buffer, sizeof(buffer), 0);

        if (nr < 0) {
            if (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK) {
                return 0;
            }

            perror("recv");
            remove_client(i);
            return -1;
        }

        if (nr == 0) {
            printf("client disconnected\n");
            remove_client(i);
            return -1;
        }
        if (clients[i].role == UNDEFINED) {
            size_t index = 0;
            while (index < (size_t)nr && buffer[index] != ' ' &&
                   buffer[index] != '\n' && buffer[index] != '\r' &&
                   buffer[index] != '\0') {
                index++;
            }
            char arg[index + 1];

            memcpy(arg, buffer, index);
            arg[index] = '\0';

            const char *message = buffer;
            size_t message_len = (size_t)nr;

            if (!strcmp(arg, "PUB")) {
                clients[i].role = PUB;
                clients[i].topic = 0;
                message = "successfully been a publisher \n";
                message_len = strlen(message);
            } else if (!strcmp(arg, "SUB")) {
                clients[i].role = SUB;
                clients[i].topic = 0;
                message = "successfully been a subscriber \n";
                message_len = strlen(message);
            }

            if (send_message(clients[i].fd->fd, message, message_len) < 0) {
                remove_client(i);
                return -1;
            }
        } else if (clients[i].role == PUB) {
            for (uint32_t j = 1; j < count; j++) {
                if (clients[j].topic == clients[i].topic &&
                    clients[j].role == SUB) {

                    if (send_message(clients[j].fd->fd, buffer, (size_t)nr) <
                        0) {
                        printf("subscriber send failed\n");
                    }
                }
            }
        } else if (clients[i].role == SUB) {
                char *message = "you cannot send anything when you are "
                                "subscriber wait for data bitch\n";
                size_t message_len = strlen(message);
                if (send_message(clients[i].fd->fd, message, message_len) < 0) {
                    remove_client(i);
                    return -1;
                };
        }
    } else if (fds[i].revents & POLLHUP) {
        printf("client disconnected\n");
        remove_client(i);
        return -1;
    }
    return 0;
}

int server_listen(int server_fd, uint16_t port) {
    struct sockaddr_in address = {0};
    socklen_t addrlen = sizeof(address);
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = INADDR_ANY;
    address.sin_port = htons(port);

    int err = bind(server_fd, (struct sockaddr *)&address, sizeof(address));
    if (err < 0) {
        perror("bind failed");
        return err;
    }

    err = listen(server_fd, SOMAXCONN);
    if (err < 0) {
        return err;
    }
    fds[0].fd = server_fd;
    fds[0].events = POLLIN;
    count = 1;
    int running = 1;
    while (running && poll(fds, (nfds_t)count, -1)) {
        if (fds[0].revents & POLLIN) {
            int new_socket =
                accept(fds[0].fd, (struct sockaddr *)&address, &addrlen);

            if (new_socket < 0) {
                perror("accept");
            } else if (count >= POLL_SIZE) {
                close(new_socket);
            } else {
                clients[count].fd->fd = new_socket;
                clients[count].fd->events = POLLIN;
                clients[count].fd->revents = 0;

                clients[count].role = UNDEFINED;
                clients[count].topic = 0;
                count += 1;
                char *message = "polled and get request \n";
                if (send_message(clients[count].fd->fd, message,
                                 strlen(message)) < 0) {
                    remove_client(count);
                }
            }
        }
        for (uint32_t i = 1; i < count; i++) {
            if (handle_client(i) < 0)
                i--;
        }
    }

    return 0;
}

int server(void) {
    int server_fd;
    int opt = 1;
    server_fd = socket(AF_INET, SOCK_STREAM, 0);
    if (server_fd < 0) {
        perror("socket failed");
        return server_fd;
    }

    int sock_err =
        setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
    if (sock_err) {
        perror("setsockopt");
        close(server_fd);
        return sock_err;
    }

    return server_fd;
}

void init_clients(void) {
    for (size_t i = 0; i < POLL_SIZE; i++) {
        clients[i].fd = &fds[i];
        clients[i].role = UNDEFINED;
        clients[i].topic = 0;
    }
}

int main(void) {
    init_clients();
    int server_fd = server();
    if (server_fd < 0) {
        printf("error occcured when creating server \n");
        return -1;
    }
    int err = server_listen(server_fd, 8080);
    if (err) {
        printf("error occured when listening \n");
        return err;
    }
    printf("server successfully started and closed \n");
    return 0;
}
