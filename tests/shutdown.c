// stops a server that has workers, clients and messages waiting to be sent.
// every thread must finish and every descriptor must be closed.

#define _DEFAULT_SOURCE
#include "../src/network.c"

#include <arpa/inet.h>

static Server srv;
static uint16_t port;

static int count_fds(void) {
    int count = 0;

    for (int fd = 0; fd < 1024; fd++) {
        if (fcntl(fd, F_GETFD) >= 0)
            count++;
    }

    return count;
}

static void *serve(void *arg) {
    (void)arg;
    server_las(&srv);
    return NULL;
}

static int join(const char *command) {
    struct sockaddr_in address = {0};

    address.sin_family = AF_INET;
    address.sin_port = htons(port);
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);

    int fd = socket(AF_INET, SOCK_STREAM, 0);

    if (connect(fd, (struct sockaddr *)&address, sizeof(address)) < 0) {
        perror("connect");
        exit(1);
    }

    send(fd, command, strlen(command), 0);
    usleep(50000);
    return fd;
}

int main(int argc, char **argv) {
    port = (uint16_t)(argc > 1 ? atoi(argv[1]) : 18099);

    // a hang is a failure
    alarm(20);

    int before = count_fds();

    Config wanted = config_default();
    wanted.port = port;
    wanted.workers = 3;
    wanted.max_clients = 3;
    srv = make_server(&wanted);

    pthread_t thread;
    pthread_create(&thread, NULL, serve, NULL);
    usleep(300000);

    int clients[8];

    for (int i = 0; i < 7; i++)
        clients[i] = join("SUB t\n");
    clients[7] = join("PUB t\n");

    char line[1024];
    memset(line, 'x', sizeof(line));
    memcpy(line, "SEND t ", 7);
    line[sizeof(line) - 1] = '\n';

    // nobody reads these
    for (int i = 0; i < 3000; i++)
        send(clients[7], line, sizeof(line), 0);

    // master sees it as an error after the next event. publishing does not wake
    // it up, a client that leaves does.
    close(srv.server_fd);
    close(clients[0]);
    pthread_join(thread, NULL);

    for (int i = 1; i < 8; i++)
        close(clients[i]);

    int after = count_fds();

    printf("descriptors: %d before, %d after\n", before, after);
    return before == after ? 0 : 1;
}
