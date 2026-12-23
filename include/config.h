#ifndef RELAY_CONFIG
#define RELAY_CONFIG

#include <stddef.h>
#include <stdint.h>

// everything that can be tuned, in one place. start with config_default, change
// what you want and give it to make_server. it does not change while the server
// is running. every field is also a command line option, see config.c.
typedef struct {
    uint32_t port;

    // 0 serves everybody from one thread
    uint32_t workers;

    // for each worker, or for the whole server without workers
    uint32_t max_clients;

    // messages kept for every topic for new and returning subscribers, 0 keeps
    // nothing
    uint32_t history;

    // topics without any client are kept only for their history. when there are
    // more than this, the one that is unused for the longest time is deleted.
    uint32_t idle_topics;

    // history is also saved in this directory, NULL keeps it only in memory
    const char *data;

    // --- sizes in bytes ---

    // longest line a client can send, '\n' included
    uint32_t line_size;

    // a stream of messages moves in blocks up to this size: one recv from the
    // publisher, one block in the mailboxes and one send for each subscriber.
    //
    // it is also the most bytes for one send. macos can take a part of the data
    // and still return ENOBUFS, then nobody knows how much was sent and trying
    // again would corrupt the stream. up to SO_SNDLOWAT it takes all or
    // nothing, so prepare_socket makes them equal.
    uint32_t block_size;

    // a client that falls behind more than this gets disconnected. history for
    // one subscriber is at most half of it.
    uint32_t client_buffer;

    // how much the kernel keeps for a client that reads slowly, only for macos.
    // it would grow it up to 4 MB, but the whole machine shares one pool for
    // that (kern.ipc.nmbclusters, 2 KB each). when it is finished tcp cannot
    // send even the acks and everybody stops. the price is the speed of one far
    // client, it gets at most this much in one round trip.
    uint32_t kernel_buffer;

    // publishers are paused while a mailbox has more than this. everything
    // waits behind these bytes, other topics too, so a big limit is only
    // latency.
    uint32_t mailbox_size;

    // a new snapshot is taken when the log on disk is bigger than this and the
    // last snapshot
    uint32_t log_size;

    // how much can wait for the disk. after this lines are not written, a
    // snapshot is taken instead: memory still has everything that is needed.
    uint32_t disk_buffer;

    // --- times in milliseconds ---

    // published lines are collected this long before they are written to disk
    uint32_t write_delay;

    // and this often they are forced to the disk, for power failures
    uint32_t sync_interval;
} Config;

Config config_default(void);

// changes only what is given. returns -1 after writing what is wrong to stderr.
int config_parse(Config *config, int argc, char **argv);

// returns what is wrong, NULL if it can be used
const char *config_check(const Config *config);

#endif
