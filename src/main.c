#include "network.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define MAX_HISTORY 100000

static int parse_number(const char *text, long min, long max, uint32_t *out) {
    char *end = NULL;
    long value = strtol(text, &end, 10);

    if (end == text || *end != '\0' || value < min || value > max)
        return -1;

    *out = (uint32_t)value;
    return 0;
}

int main(int argc, char **argv) {
    Server srv = make_server();

    if (srv.server_fd < 0)
        return 1;

    int valid = 1;
    uint32_t port = 8080;

    for (int i = 1; i < argc && valid; i++) {
        if (!strcmp(argv[i], "--no-workers")) {
            srv.use_workers = 0;

        } else if (!strcmp(argv[i], "--workers")) {
            srv.use_workers = 1;
            srv.worker_count = DEFAULT_WORKERS;

            // number is optional
            if (i + 1 < argc && strncmp(argv[i + 1], "--", 2) != 0)
                valid = parse_number(argv[++i], 1, MAX_WORKERS,
                                     &srv.worker_count) == 0;

        } else if (!strcmp(argv[i], "--history") && i + 1 < argc) {
            valid = parse_number(argv[++i], 0, MAX_HISTORY, &srv.history) == 0;

        } else if (!strcmp(argv[i], "--port") && i + 1 < argc) {
            valid = parse_number(argv[++i], 1, UINT16_MAX, &port) == 0;

        } else {
            valid = 0;
        }
    }

    if (!valid) {
        fprintf(stderr,
                "usage: %s [--workers [1-%d] | --no-workers] "
                "[--history 0-%d] [--port 1-65535]\n",
                argv[0], MAX_WORKERS, MAX_HISTORY);
        server_close(&srv);
        return 1;
    }

    int err = server_las(&srv, (uint16_t)port);

    server_close(&srv);

    return err < 0 ? 1 : 0;
}
