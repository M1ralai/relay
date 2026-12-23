#ifndef _DEFAULT_SOURCE
#define _DEFAULT_SOURCE
#endif

#include "config.h"
#include "network.h"
#include "storage.h"
#include <pthread.h>
#include <signal.h>
#include <stdio.h>

#ifdef _WIN32

// ctrl-c, closing the window or shutdown of the system. the process ends when
// this returns, saves what is waiting for the disk before it.
static BOOL WINAPI save_before_exit(DWORD event) {
    (void)event;
    storage_close();
    return FALSE;
}

static int catch_signals(void) {
    return SetConsoleCtrlHandler(save_before_exit, TRUE) ? 0 : -1;
}

#else

static sigset_t stop_signals;

// saves what is waiting for the disk, then the signal does what it always does
static void *wait_for_signal(void *arg) {
    int number = 0;

    (void)arg;

    if (sigwait(&stop_signals, &number) == 0) {
        storage_close();
        signal(number, SIG_DFL);
        pthread_sigmask(SIG_UNBLOCK, &stop_signals, NULL);
        raise(number);
    }

    return NULL;
}

// all other threads inherit the blocked signals, so call it before them
static int catch_signals(void) {
    pthread_t thread;

    sigemptyset(&stop_signals);
    sigaddset(&stop_signals, SIGINT);
    sigaddset(&stop_signals, SIGTERM);
    pthread_sigmask(SIG_BLOCK, &stop_signals, NULL);

    if (pthread_create(&thread, NULL, wait_for_signal, NULL) != 0)
        return -1;

    pthread_detach(thread);
    return 0;
}

#endif

int main(int argc, char **argv) {
    Config config = config_default();

    if (config_parse(&config, argc, argv) < 0)
        return 1;

    Server srv = make_server(&config);

    if (srv.server_fd < 0)
        return 1;

    if (config.data != NULL && catch_signals() < 0) {
        fprintf(stderr, "signal thread could not be started\n");
        server_close(&srv);
        return 1;
    }

    int err = server_las(&srv);

    server_close(&srv);

    return err < 0 ? 1 : 0;
}
