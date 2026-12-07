#ifndef RELAY_NETWORK
#define RELAY_NETWORK

#include <stdint.h>
#include <poll.h>

#define POLL_SIZE 1024
#define WORKER_POLL_SIZE 512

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
    int use_workers;
    int master_fd; // -1 unless this Server belongs to a worker thread
    int error;

    Client clients[POLL_SIZE];
    struct pollfd fds[POLL_SIZE];

    uint32_t count;
} Server;

Server make_server(void);
int server_las(Server *srv, uint16_t port);

#endif
