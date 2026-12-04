#ifndef RELAY_NETWORK
#define RELAY_NETWORK

#include <stdint.h>
#include <poll.h>

#define POLL_SIZE 1024

typedef uint32_t topic_id;

typedef enum {
    UNDEFINED = 0,
    PUB = 1,
    SUB = 2,
} ClientRole;

typedef struct {
    topic_id topic;
    ClientRole role;
} Client;

typedef struct {
    int server_fd;

    Client clients[POLL_SIZE];
    struct pollfd fds[POLL_SIZE];

    uint32_t count;
} Server;

Server make_server(void);
int server_las(Server *srv, uint16_t port);

#endif
