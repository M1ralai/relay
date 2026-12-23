#include "config.h"
#include "topic.h"

#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

// used when --workers is given without a number
#define USUAL_WORKERS 4

#define MB (1024u * 1024)

typedef struct {
    const char *name;
    size_t offset;
    uint32_t min;
    uint32_t max;
    const char *help;
} Option;

#define OPTION(name, field, min, max, help)                                    \
    { name, offsetof(Config, field), min, max, help }

static const Option options[] = {
    OPTION("--port", port, 1, UINT16_MAX, "tcp port"),
    OPTION("--workers", workers, 1, MAX_WORKERS,
           "threads, number is optional"),
    OPTION("--max-clients", max_clients, 1, 1000000, "for each worker"),
    OPTION("--history", history, 0, 100000, "messages kept for every topic"),
    OPTION("--idle-topics", idle_topics, 0, 100000000,
           "topics kept only for their history"),
    OPTION("--line-size", line_size, 512, MB / 4, "longest line, bytes"),
    OPTION("--block-size", block_size, 2048, MB, "most bytes sent at once"),
    OPTION("--client-buffer", client_buffer, 4096, 1024 * MB,
           "a client that is more behind is dropped, bytes"),
    OPTION("--kernel-buffer", kernel_buffer, 2048, 64 * MB,
           "send buffer of the socket on macos, bytes"),
    OPTION("--mailbox-size", mailbox_size, 1, 1024 * MB,
           "publishers wait after this, bytes"),
    OPTION("--log-size", log_size, 1, 4095 * MB,
           "a snapshot is taken after this, bytes"),
    OPTION("--disk-buffer", disk_buffer, 1, 4095 * MB,
           "most bytes waiting for the disk"),
    OPTION("--write-delay", write_delay, 0, 1000,
           "ms before writing to the disk"),
    OPTION("--sync-interval", sync_interval, 0, 3600000,
           "ms between two syncs of the disk"),
};

#define OPTION_COUNT (sizeof(options) / sizeof(options[0]))

Config config_default(void) {
    Config config = {
        .port = 8080,
        .workers = 0,
        .max_clients = 1023,
        .history = 0,
        .idle_topics = 10000,
        .data = NULL,
        .line_size = 1024,
        .block_size = 16 * 1024,
        .client_buffer = 8 * MB,
        .kernel_buffer = 64 * 1024,
        .mailbox_size = 32 * 1024,
        .log_size = 256 * MB,
        .disk_buffer = 64 * MB,
        .write_delay = 5,
        .sync_interval = 1000,
    };

    return config;
}

static void print_usage(const char *program) {
    Config config = config_default();

    fprintf(stderr, "usage: %s [options]\n", program);
    fprintf(stderr, "  %-16s %s\n", "--no-workers", "one thread, default");
    fprintf(stderr, "  %-16s %s\n", "--data",
            "directory for saving history, needs --history");

    for (size_t i = 0; i < OPTION_COUNT; i++) {
        uint32_t value;

        memcpy(&value, (const char *)&config + options[i].offset,
               sizeof(value));
        fprintf(stderr, "  %-16s %s (%u-%u, default %u)\n", options[i].name,
                options[i].help, options[i].min, options[i].max, value);
    }
}

static int parse_number(const char *text, const Option *option,
                        uint32_t *value) {
    char *end = NULL;

    errno = 0;

    long long number = strtoll(text, &end, 10);

    if (end == text || *end != '\0' || errno != 0 || number < option->min ||
        number > option->max)
        return -1;

    *value = (uint32_t)number;
    return 0;
}

static const Option *find_option(const char *name) {
    for (size_t i = 0; i < OPTION_COUNT; i++) {
        if (!strcmp(options[i].name, name))
            return &options[i];
    }

    return NULL;
}

int config_parse(Config *config, int argc, char **argv) {
    for (int i = 1; i < argc; i++) {
        const Option *option = find_option(argv[i]);
        const char *next = i + 1 < argc ? argv[i + 1] : NULL;
        uint32_t value = 0;

        if (!strcmp(argv[i], "--no-workers")) {
            config->workers = 0;
            continue;
        }

        if (!strcmp(argv[i], "--data") && next != NULL) {
            config->data = next;
            i++;
            continue;
        }

        if (option != NULL && !strcmp(argv[i], "--workers") &&
            (next == NULL || !strncmp(next, "--", 2))) {
            value = USUAL_WORKERS;

        } else if (option != NULL && next != NULL &&
                   parse_number(next, option, &value) == 0) {
            i++;

        } else {
            fprintf(stderr, "invalid option: %s %s\n", argv[i],
                    option != NULL && next != NULL ? next : "");
            print_usage(argv[0]);
            return -1;
        }

        memcpy((char *)config + option->offset, &value, sizeof(value));
    }

    const char *problem = config_check(config);

    if (problem != NULL) {
        fprintf(stderr, "invalid options: %s\n", problem);
        print_usage(argv[0]);
        return -1;
    }

    return 0;
}

const char *config_check(const Config *config) {
    for (size_t i = 0; i < OPTION_COUNT; i++) {
        uint32_t value;

        memcpy(&value, (const char *)config + options[i].offset, sizeof(value));

        // no workers is not a number for the command line, but it is here
        if (value == 0 && !strcmp(options[i].name, "--workers"))
            continue;
        if (value < options[i].min || value > options[i].max)
            return options[i].name;
    }

    // a read needs space after an incomplete line
    if (config->block_size < 2 * config->line_size + 64)
        return "--block-size must be more than two times --line-size";

    // otherwise send can take a part of it
    if (config->kernel_buffer < config->block_size)
        return "--kernel-buffer cannot be smaller than --block-size";

    if (config->data != NULL && config->history == 0)
        return "--data needs --history, only history is saved";

    return NULL;
}
