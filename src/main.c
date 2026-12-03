#include <netinet/in.h>
#include <poll.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

#define POLL_SIZE 1024

typedef enum {
    UNDEFINED = 0,
    PUB = 1,
    SUB = 2,
} ClientRole;

//int handle_request(int fd) { return 0; }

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
    struct pollfd fds[POLL_SIZE];
    fds[0].fd = server_fd;
    fds[0].events = POLLIN;
    int count = 1;
    int running = 1;
    while (running && poll(fds, (nfds_t)count, -1)) {
        if (fds[0].revents & POLLIN) {
            int new_socket =
                accept(fds[0].fd, (struct sockaddr *)&address, &addrlen);
            if (new_socket != -1) {
                char *message = "polled and get request";
                send(new_socket, message, strlen(message), 0);
                fds[count].fd = new_socket;
                fds[count].events = POLLIN;
                count += 1;
            }   
        }
        for(int i = 1; i < count; i++) {
            if(fds[i].revents & POLLIN) {
                char buffer[1024];
                ssize_t ns = recv(fds[i].fd, buffer, 1024, 0);
                if(ns < 0) {
                    printf("receiving error occured from client");
                }
                if(ns == 0) {
                    printf("connection closing request came from client");
                    close(fds[i].fd);
                    fds[i] = fds[count];
                    count--;
                    i--;
                } else {
                    printf("message came woth polling %s", buffer);
                }
            }
        }
        /*
        int new_socket =
            accept(server_fd, (struct sockaddr *)&address, &addrlen);
        if (new_socket == -1) {
            printf("incoming connection accept error\n");
            continue;
        }


        close(new_socket);
        */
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

int main(void) {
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
