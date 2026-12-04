#include "network.h"
#include <unistd.h>

int main(void) {
    Server srv = make_server();

    if (srv.server_fd < 0)
        return 1;

    int err = server_las(&srv, 8080);

    for (uint32_t i = 1; i < srv.count; i++)
        close(srv.fds[i].fd);

    close(srv.server_fd);

    return err < 0 ? 1 : 0;
}
