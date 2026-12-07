#include "network.h"
#include <stdio.h>
#include <string.h>
#include <unistd.h>

int main(int argc, char **argv) {
    Server srv = make_server();

    if (srv.server_fd < 0)
        return 1;

    if (argc == 2 && !strcmp(argv[1], "--workers")) {
        srv.use_workers = 1;
    } else if (argc != 1 && !(argc == 2 && !strcmp(argv[1], "--no-workers"))) {
        fprintf(stderr, "usage: %s [--workers | --no-workers]\n", argv[0]);
        close(srv.server_fd);
        return 1;
    }

    int err = server_las(&srv, 8080);

    if (srv.conn != NULL)
        for (uint32_t i = 1; i < srv.conn->count; i++)
            close(srv.conn->fds[i].fd);

    close(srv.server_fd);

    return err < 0 ? 1 : 0;
}
