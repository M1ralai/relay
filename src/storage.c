#ifndef _DEFAULT_SOURCE
#define _DEFAULT_SOURCE
#endif

#include "storage.h"
#include "log.h"
#include "topic.h"

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

#define CHUNK_SIZE (1024u * 1024)
#define RECORD_MAX (16u * 1024 * 1024)
#define SNAPSHOT_STEP (64u * 1024)

#define RETRY_MIN_MS 1000
#define RETRY_MAX_MS 60000

#define PATH_SIZE 1024

// files are a list of these, lines come after it. numbers are in the byte order
// of the machine.
typedef struct {
    uint32_t length;
    uint32_t checksum;
    // of the first line, others follow it one by one
    uint64_t sequence;
} Record;

typedef struct Chunk {
    struct Chunk *next;
    size_t length;
    size_t capacity;
    char data[];
} Chunk;

typedef struct {
    Chunk *first;
    Chunk *last;
    size_t length;
} Buffer;

typedef enum { LOG, SNAPSHOT, OTHER } FileType;

typedef struct {
    FileType type;
    uint64_t number;
} File;

// does not change while storage is open
static Config config;

// shared with the publishers. taken after the topic lock, never the other way.
static pthread_mutex_t lock = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t wakeup = PTHREAD_COND_INITIALIZER;
static int is_open = 0;
// everything is written, publishers cannot continue
static int is_closed = 0;
static pthread_cond_t never = PTHREAD_COND_INITIALIZER;
static int is_stopping = 0;
static int is_waiting = 0;
// nothing is appended until the next rotate, disk is behind the memory
static int is_paused = 0;
static Buffer pending;
// what was pending at the last rotate, belongs to the old log
static Buffer rotated;

// two threads can close at the same time
static pthread_mutex_t close_lock = PTHREAD_MUTEX_INITIALIZER;
static pthread_t thread;

// only for the thread, and for open before it starts
static char directory[PATH_SIZE - 64];
static int directory_fd = -1;
static int lock_fd = -1;
static int log_fd = -1;
static uint64_t log_number;
static uint64_t log_size;
static uint64_t snapshot_size;
static int needs_snapshot;
// something could not be read, or was not there
static int is_damaged;
static int is_dirty;
static int is_failing;
static long long last_sync;
static long long retry_at;
static int retry_ms = RETRY_MIN_MS;

static long long now_ms(void) {
    struct timespec time;

    clock_gettime(CLOCK_MONOTONIC, &time);
    return (long long)time.tv_sec * 1000 + time.tv_nsec / 1000000;
}

// --- buffers ---

static void buffer_free(Buffer *buffer) {
    while (buffer->first != NULL) {
        Chunk *next = buffer->first->next;

        free(buffer->first);
        buffer->first = next;
    }

    *buffer = (Buffer){0};
}

// checksum is written later, not while everybody is waiting for the lock
static int buffer_append(Buffer *buffer, uint64_t sequence, const char *lines,
                         size_t length) {
    size_t size = sizeof(Record) + length;
    Chunk *chunk = buffer->last;

    if (length > RECORD_MAX)
        return -1;

    if (chunk == NULL || chunk->capacity - chunk->length < size) {
        size_t capacity = size > CHUNK_SIZE ? size : CHUNK_SIZE;

        chunk = malloc(sizeof(*chunk) + capacity);
        if (chunk == NULL)
            return -1;

        chunk->next = NULL;
        chunk->length = 0;
        chunk->capacity = capacity;

        if (buffer->last != NULL)
            buffer->last->next = chunk;
        else
            buffer->first = chunk;
        buffer->last = chunk;
    }

    Record record = {.length = (uint32_t)length, .sequence = sequence};

    memcpy(chunk->data + chunk->length, &record, sizeof(record));
    memcpy(chunk->data + chunk->length + sizeof(record), lines, length);
    chunk->length += size;
    buffer->length += size;
    return 0;
}

// it only has to notice a half written or damaged record, 8 bytes at a time
// is much faster than a crc
static uint32_t get_checksum(const Record *record, const char *lines) {
    const uint64_t prime = 0x9e3779b97f4a7c15u;
    uint64_t hash = (record->sequence ^ prime) * prime ^ record->length;

    for (size_t i = 0; i < record->length; i += 8) {
        uint64_t word = 0;
        size_t left = record->length - i;

        if (left >= 8)
            memcpy(&word, lines + i, 8);
        else
            memcpy(&word, lines + i, left);

        hash = (hash ^ word) * prime;
        hash ^= hash >> 32;
    }

    return (uint32_t)(hash ^ hash >> 29);
}

// --- files ---

static void get_path(char *path, const char *type, uint64_t number,
                     const char *ending) {
    snprintf(path, PATH_SIZE, "%s/%s-%llu%s", directory, type,
             (unsigned long long)number, ending);
}

static File parse_name(const char *name) {
    File file = {.type = OTHER};
    const char *number = NULL;
    char *end = NULL;

    if (!strncmp(name, "log-", 4)) {
        file.type = LOG;
        number = name + 4;
    } else if (!strncmp(name, "snapshot-", 9)) {
        file.type = SNAPSHOT;
        number = name + 9;
    }

    // "log-3.damaged" is not ours
    if (number != NULL) {
        file.number = strtoull(number, &end, 10);
        if (*number < '0' || *number > '9' || *end != '\0')
            file.type = OTHER;
    }

    return file;
}

static int sync_file(int fd) {
#ifdef F_FULLFSYNC
    // fsync of macos leaves the data in the cache of the disk
    if (fcntl(fd, F_FULLFSYNC) == 0)
        return 0;
#endif
    return fsync(fd);
}

static int write_all(int fd, const char *data, size_t length) {
    while (length > 0) {
        ssize_t written = write(fd, data, length);

        if (written < 0 && errno == EINTR)
            continue;
        if (written <= 0)
            return -1;

        data += written;
        length -= (size_t)written;
    }

    return 0;
}

static int write_buffer(int fd, Buffer *buffer) {
    for (Chunk *chunk = buffer->first; chunk != NULL; chunk = chunk->next) {
        size_t offset = 0;

        while (offset < chunk->length) {
            Record record;

            memcpy(&record, chunk->data + offset, sizeof(record));
            record.checksum = get_checksum(
                &record, chunk->data + offset + sizeof(record));
            memcpy(chunk->data + offset, &record, sizeof(record));
            offset += sizeof(record) + record.length;
        }

        if (write_all(fd, chunk->data, chunk->length) < 0)
            return -1;
    }

    return 0;
}

// always a new file, the end of a log from an earlier run can be half written
static int open_log(void) {
    char path[PATH_SIZE];

    get_path(path, "log", ++log_number, "");
    log_fd = open(path, O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0600);
    log_size = 0;
    return log_fd < 0 ? -1 : 0;
}

static void close_log(void) {
    if (log_fd >= 0)
        close(log_fd);
    log_fd = -1;
    is_dirty = 0;
}

static int sync_log(void) {
    last_sync = now_ms();

    if (!is_dirty)
        return 0;

    is_dirty = 0;
    return sync_file(log_fd);
}

// a snapshot has everything that these had
static void delete_older_files(uint64_t number) {
    DIR *opened = opendir(directory);
    struct dirent *entry;

    if (opened == NULL)
        return;

    while ((entry = readdir(opened)) != NULL) {
        File file = parse_name(entry->d_name);

        if (file.type != OTHER && file.number < number)
            unlinkat(directory_fd, entry->d_name, 0);
    }

    closedir(opened);
}

// --- thread ---

// writing stops until a snapshot succeeds. publishing goes on.
static void fail(const char *what) {
    int saved = errno;

    if (!is_failing) {
        log_errno(what);
        log_line("storage: history is not being saved, trying again");
    }

    is_failing = 1;
    needs_snapshot = 1;
    retry_at = now_ms() + retry_ms;
    retry_ms = retry_ms * 2 > RETRY_MAX_MS ? RETRY_MAX_MS : retry_ms * 2;

    // do not leave an empty file for every try
    if (log_fd >= 0 && log_size == 0) {
        char path[PATH_SIZE];

        get_path(path, "log", log_number, "");
        unlink(path);
    }
    close_log();

    pthread_mutex_lock(&lock);
    is_paused = 1;
    buffer_free(&pending);
    pthread_mutex_unlock(&lock);

    errno = saved;
}

static int write_log(Buffer *buffer) {
    if (buffer->first == NULL || log_fd < 0) {
        buffer_free(buffer);
        return 0;
    }

    int err = write_buffer(log_fd, buffer);

    log_size += buffer->length;
    is_dirty = 1;
    buffer_free(buffer);

    if (err < 0)
        fail("storage: write");
    return err;
}

static int write_pending(void) {
    pthread_mutex_lock(&lock);
    Buffer buffer = pending;
    pending = (Buffer){0};
    pthread_mutex_unlock(&lock);

    if (write_log(&buffer) < 0)
        return -1;

    if (now_ms() - last_sync >= config.sync_interval && sync_log() < 0) {
        fail("storage: sync");
        return -1;
    }

    return 0;
}

static int save_line(void *context, uint64_t sequence, const char *line,
                     size_t length) {
    return buffer_append(context, sequence, line, length);
}

// history does not have to fit into memory twice and publishers do not wait for
// all of it, it is copied in small steps. new lines go to the new log meanwhile.
static int write_snapshot(int fd, uint64_t last) {
    TopicCursor cursor = {0};
    int more = 1;

    snapshot_size = 0;

    while (more) {
        Buffer step = {0};

        more = topic_copy_history(&cursor, last, SNAPSHOT_STEP, save_line,
                                  &step);

        int err = more < 0 ? -1 : write_buffer(fd, &step);

        snapshot_size += step.length;
        buffer_free(&step);

        if (err < 0) {
            fail("storage: snapshot");
            return -1;
        }
        if (write_pending() < 0)
            return -1;
    }

    if (sync_file(fd) < 0) {
        fail("storage: snapshot sync");
        return -1;
    }

    return 0;
}

static void take_snapshot(void) {
    char temporary[PATH_SIZE];
    char path[PATH_SIZE];

    uint64_t last = topic_start_snapshot();

    // the old log must be complete, it is needed if we crash before the end
    if (write_log(&rotated) < 0)
        return;
    if (sync_log() < 0) {
        fail("storage: sync");
        return;
    }

    close_log();
    if (open_log() < 0) {
        fail("storage: new log");
        return;
    }

    get_path(temporary, "snapshot", log_number, ".tmp");
    get_path(path, "snapshot", log_number, "");

    int fd = open(temporary, O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0600);

    if (fd < 0) {
        fail("storage: snapshot");
        return;
    }

    int err = write_snapshot(fd, last);

    close(fd);

    if (err == 0 &&
        (rename(temporary, path) < 0 || sync_file(directory_fd) < 0)) {
        fail("storage: snapshot rename");
        err = -1;
    }

    if (err < 0) {
        unlink(temporary);
        return;
    }

    delete_older_files(log_number);

    if (is_failing)
        log_line("storage: history is being saved again");

    is_failing = 0;
    needs_snapshot = 0;
    retry_at = 0;
    retry_ms = RETRY_MIN_MS;
}

// returns when there is something to do. until is in now_ms, -1 is forever
static void wait_until_locked(long long until) {
    long long left = until - now_ms();

    is_waiting = 1;

    if (until < 0) {
        pthread_cond_wait(&wakeup, &lock);
    } else if (left > 0) {
        struct timespec time;

        clock_gettime(CLOCK_REALTIME, &time);
        time.tv_sec += (time_t)(left / 1000);
        time.tv_nsec += (long)(left % 1000) * 1000000;
        if (time.tv_nsec >= 1000000000) {
            time.tv_sec++;
            time.tv_nsec -= 1000000000;
        }
        pthread_cond_timedwait(&wakeup, &lock, &time);
    }

    is_waiting = 0;
}

// leaves a file that tells the next start that nothing is missing
static int write_clean(void) {
    char path[PATH_SIZE];
    char text[64];
    TopicState state = topic_get_state();
    int length = snprintf(text, sizeof(text), "%llu %u\n",
                          (unsigned long long)state.forgotten, state.history);

    snprintf(path, sizeof(path), "%s/clean", directory);

    int fd = open(path, O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0600);

    if (fd < 0)
        return -1;

    int err = write_all(fd, text, (size_t)length);

    if (err == 0)
        err = sync_file(fd);
    close(fd);

    return err == 0 ? sync_file(directory_fd) : -1;
}

// the last write. publishers are stopped first, so nothing can come after it.
static void finish(void) {
    pthread_mutex_lock(&lock);
    is_closed = 1;
    int is_complete = !is_paused;
    pthread_mutex_unlock(&lock);

    write_pending();

    if (log_fd < 0)
        return;

    if (sync_log() < 0)
        fail("storage: sync");
    else if (is_complete && write_clean() < 0)
        log_errno("storage: clean");
}

static void *storage_main(void *arg) {
    int stop = 0;

    (void)arg;

    while (!stop) {
        pthread_mutex_lock(&lock);

        while (1) {
            int wants_snapshot = is_paused || needs_snapshot;
            long long until = -1;

            if (is_dirty)
                until = last_sync + config.sync_interval;
            if (wants_snapshot && (until < 0 || retry_at < until))
                until = retry_at;

            if (is_stopping || pending.first != NULL ||
                (until >= 0 && until <= now_ms()))
                break;

            wait_until_locked(until);
        }

        stop = is_stopping;
        pthread_mutex_unlock(&lock);

        if (!stop) {
            // many small publishes become one write
            struct timespec delay = {
                .tv_sec = config.write_delay / 1000,
                .tv_nsec = (long)(config.write_delay % 1000) * 1000000};
            nanosleep(&delay, NULL);
        }

        write_pending();

        pthread_mutex_lock(&lock);
        int wants_snapshot = is_paused;
        pthread_mutex_unlock(&lock);

        // a slow start is not a reason to delay the exit, a hole is
        if (!stop && needs_snapshot)
            wants_snapshot = 1;
        if (log_size > config.log_size && log_size > snapshot_size)
            wants_snapshot = 1;

        if (wants_snapshot && (stop || now_ms() >= retry_at)) {
            take_snapshot();
            write_pending();
        }

        if (stop)
            finish();
    }

    return NULL;
}

// --- publishers ---

void storage_append(uint64_t last, uint32_t line_count, const char *lines,
                    size_t length) {
    pthread_mutex_lock(&lock);

    while (is_closed)
        pthread_cond_wait(&never, &lock);

    if (is_open && !is_paused) {
        int was_empty = pending.first == NULL;

        if (pending.length + length > config.disk_buffer ||
            buffer_append(&pending, last - line_count + 1, lines, length) < 0)
            is_paused = 1;

        if (is_waiting && (was_empty || is_paused))
            pthread_cond_signal(&wakeup);
    }

    pthread_mutex_unlock(&lock);
}

void storage_rotate(void) {
    pthread_mutex_lock(&lock);

    rotated = pending;
    pending = (Buffer){0};
    is_paused = 0;

    pthread_mutex_unlock(&lock);
}

// --- loading ---

// keeps a copy, the original is deleted by the next snapshot
static void keep_damaged(const char *path) {
    char copy[PATH_SIZE + 16];

    snprintf(copy, sizeof(copy), "%s.damaged", path);
    if (link(path, copy) < 0 && errno != EEXIST)
        log_errno("storage: damaged file could not be kept");
    log_line("storage: %s is damaged, the rest of it is skipped", path);
}

// returns -1 if topics have no memory, 1 if lines are not valid
static int load_lines(uint64_t sequence, const char *lines, size_t length) {
    size_t start = 0;

    while (start < length) {
        const char *end = memchr(lines + start, '\n', length - start);

        if (end == NULL)
            return 1;

        size_t line_length = (size_t)(end - (lines + start)) + 1;
        int result = topic_load(sequence++, lines + start, line_length);

        if (result != 0)
            return result;
        start += line_length;
    }

    return 0;
}

static int load_file(const char *type, uint64_t number) {
    char path[PATH_SIZE];
    Record record;
    size_t capacity = 0;
    char *lines = NULL;
    int result = 0;

    get_path(path, type, number, "");

    FILE *file = fopen(path, "rb");

    if (file == NULL) {
        log_errno(path);
        return -1;
    }

    while (1) {
        size_t size = fread(&record, 1, sizeof(record), file);

        if (size == 0 && !ferror(file))
            break;

        if (size == sizeof(record)) {
            if (record.length == 0 || record.length > RECORD_MAX) {
                result = 1;
                break;
            }

            if (record.length > capacity) {
                char *grown = realloc(lines, record.length);

                if (grown == NULL) {
                    log_errno(path);
                    result = -1;
                    break;
                }
                lines = grown;
                capacity = record.length;
            }

            size += fread(lines, 1, record.length, file);
        }

        if (ferror(file)) {
            log_errno(path);
            result = -1;
            break;
        }

        // normal for a log after a crash, this write was not finished
        if (size < sizeof(record) || size < sizeof(record) + record.length) {
            if (!strcmp(type, "snapshot")) {
                result = 1;
                break;
            }
            log_line("storage: the last write of %s is not complete", path);
            is_damaged = 1;
            break;
        }

        result = record.checksum == get_checksum(&record, lines)
                     ? load_lines(record.sequence, lines, record.length)
                     : 1;
        if (result != 0)
            break;
    }

    if (result > 0) {
        keep_damaged(path);
        is_damaged = 1;
        result = 0;
    }

    free(lines);
    fclose(file);
    return result;
}

static int compare_numbers(const void *a, const void *b) {
    uint64_t left = *(const uint64_t *)a;
    uint64_t right = *(const uint64_t *)b;

    return (left > right) - (left < right);
}

// the file is deleted, it must not be there if this run crashes. returns 0 if
// there is none.
static int take_clean(TopicState *state) {
    char path[PATH_SIZE];
    unsigned long long forgotten = 0;
    int is_valid = 0;

    snprintf(path, sizeof(path), "%s/clean", directory);

    FILE *file = fopen(path, "r");

    if (file == NULL)
        return errno == ENOENT ? 0 : -1;

    char end = 0;

    is_valid = fscanf(file, "%llu %u%c", &forgotten, &state->history, &end) ==
                   3 &&
               end == '\n';
    state->forgotten = forgotten;
    fclose(file);

    if (unlink(path) < 0 || sync_file(directory_fd) < 0)
        return -1;

    return is_valid;
}

// the last snapshot, then the logs after it from old to new
static int load_directory(void) {
    DIR *opened = opendir(directory);
    struct dirent *entry;
    uint64_t *logs = NULL;
    size_t count = 0;
    size_t capacity = 0;
    uint64_t snapshot = 0;
    TopicState state = {0};
    int is_clean = 0;
    int err = -1;

    if (opened == NULL) {
        log_errno(directory);
        return -1;
    }

    while (errno = 0, (entry = readdir(opened)) != NULL) {
        File file = parse_name(entry->d_name);
        size_t length = strlen(entry->d_name);

        if (!strncmp(entry->d_name, "snapshot-", 9) && length > 4 &&
            !strcmp(entry->d_name + length - 4, ".tmp"))
            unlinkat(directory_fd, entry->d_name, 0);

        if (file.type == OTHER)
            continue;
        if (file.number > log_number)
            log_number = file.number;

        if (file.type == SNAPSHOT) {
            if (file.number > snapshot)
                snapshot = file.number;
            continue;
        }

        if (count == capacity) {
            capacity = capacity ? capacity * 2 : 16;

            uint64_t *grown = realloc(logs, capacity * sizeof(*logs));

            if (grown == NULL)
                goto done;
            logs = grown;
        }
        logs[count++] = file.number;
    }

    if (errno != 0)
        goto done;

    is_clean = take_clean(&state);
    if (is_clean < 0)
        goto done;

    if (snapshot > 0 && load_file("snapshot", snapshot) < 0)
        goto loaded;

    if (count > 0)
        qsort(logs, count, sizeof(*logs), compare_numbers);

    for (size_t i = 0; i < count; i++) {
        if (logs[i] >= snapshot && load_file("log", logs[i]) < 0)
            goto loaded;
    }

    // many short runs must not leave many files
    needs_snapshot = count > 0;
    err = topic_finish_load(is_clean && !is_damaged ? &state : NULL);
done:
    if (err < 0)
        log_errno(directory);
loaded:
    free(logs);
    closedir(opened);
    return err;
}

static void close_files(void) {
    close_log();
    if (directory_fd >= 0)
        close(directory_fd);
    if (lock_fd >= 0)
        close(lock_fd);
    directory_fd = -1;
    lock_fd = -1;
}

int storage_open(const Config *given) {
    char lock_path[PATH_SIZE];
    const char *path = given->data;

    config = *given;

    if (strlen(path) >= sizeof(directory)) {
        log_line("storage: path is too long");
        return -1;
    }
    strcpy(directory, path);

    if (mkdir(directory, 0700) < 0 && errno != EEXIST) {
        log_errno(directory);
        return -1;
    }

    snprintf(lock_path, sizeof(lock_path), "%s/lock", directory);
    directory_fd = open(directory, O_RDONLY | O_CLOEXEC);
    lock_fd = open(lock_path, O_RDWR | O_CREAT | O_CLOEXEC, 0600);

    if (directory_fd < 0 || lock_fd < 0) {
        log_errno(directory);
        goto fail;
    }
    if (flock(lock_fd, LOCK_EX | LOCK_NB) < 0) {
        log_errno("storage: directory is used by another server");
        goto fail;
    }

    log_number = 0;
    snapshot_size = 0;
    is_failing = 0;
    is_damaged = 0;
    retry_at = 0;
    retry_ms = RETRY_MIN_MS;
    last_sync = now_ms();

    if (load_directory() < 0)
        goto fail;
    if (open_log() < 0 || sync_file(directory_fd) < 0) {
        log_errno("storage: new log");
        goto fail;
    }

    // a signal can call close at any moment
    pthread_mutex_lock(&lock);
    is_stopping = 0;
    is_paused = 0;
    is_closed = 0;
    is_open = pthread_create(&thread, NULL, storage_main, NULL) == 0;
    int started = is_open;
    pthread_mutex_unlock(&lock);

    if (!started) {
        log_line("storage: thread could not be started");
        goto fail;
    }

    return 0;

fail:
    close_files();
    return -1;
}

void storage_close(void) {
    pthread_mutex_lock(&close_lock);

    pthread_mutex_lock(&lock);
    int was_open = is_open;
    is_stopping = 1;
    pthread_cond_signal(&wakeup);
    pthread_mutex_unlock(&lock);

    if (was_open) {
        pthread_join(thread, NULL);

        pthread_mutex_lock(&lock);
        is_open = 0;
        buffer_free(&pending);
        pthread_mutex_unlock(&lock);

        close_files();
    }

    pthread_mutex_unlock(&close_lock);
}
