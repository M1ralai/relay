#include "subscribers.h"

#include <stdlib.h>
#include <string.h>

static int append_slot(SlotList *list, uint32_t slot) {
    if (list->count == list->capacity) {
        uint32_t capacity = list->capacity ? list->capacity * 2 : 4;
        uint32_t *slots = realloc(list->slots, capacity * sizeof(*slots));

        if (slots == NULL)
            return -1;

        list->slots = slots;
        list->capacity = capacity;
    }

    list->slots[list->count++] = slot;
    return 0;
}

static int reserve_row(SubscriberTable *table, uint32_t slot) {
    if (slot < table->row_count)
        return 0;

    size_t count = table->row_count ? table->row_count : 64;

    while (count <= slot)
        count *= 2;

    SubscriberRow *rows = realloc(table->rows, count * sizeof(*rows));

    if (rows == NULL)
        return -1;

    memset(rows + table->row_count, 0,
           (count - table->row_count) * sizeof(*rows));
    table->rows = rows;
    table->row_count = (uint32_t)count;

    return 0;
}

// row must be empty, previous topic of this slot does not exist anymore
static void claim_row(SubscriberRow *row, topic_id id) {
    if (row->id == id)
        return;

    row->id = id;
    row->matches.generation = 0;
}

int subscribers_add(SubscriberTable *table, const Topic *topic,
                    Subscriber subscriber, uint32_t *position) {
    uint32_t slot = topic_get_slot(topic);

    if (reserve_row(table, slot) < 0)
        return -1;

    SubscriberRow *row = &table->rows[slot];

    if (row->count == row->capacity) {
        uint32_t capacity = row->capacity ? row->capacity * 2 : 4;
        Subscriber *subscribers =
            realloc(row->subscribers, capacity * sizeof(*subscribers));

        if (subscribers == NULL)
            return -1;

        row->subscribers = subscribers;
        row->capacity = capacity;
    }

    if (row->count == 0 && topic_is_wildcard(topic)) {
        if (append_slot(&table->wildcards, slot) < 0)
            return -1;

        row->filter = topic;
        row->wildcard_position = table->wildcards.count - 1;
        table->wildcards.generation++;
    }

    claim_row(row, topic_get_id(topic));

    *position = row->count;
    row->subscribers[row->count++] = subscriber;

    return 0;
}

int subscribers_remove(SubscriberTable *table, uint32_t slot, uint32_t position,
                       Subscriber *moved) {
    SubscriberRow *row = &table->rows[slot];

    row->count--;

    if (position != row->count) {
        row->subscribers[position] = row->subscribers[row->count];
        *moved = row->subscribers[position];
        return 1;
    }

    if (row->count == 0) {
        free(row->subscribers);
        row->subscribers = NULL;
        row->capacity = 0;

        if (row->filter != NULL) {
            SlotList *wildcards = &table->wildcards;
            uint32_t last = wildcards->slots[--wildcards->count];

            wildcards->slots[row->wildcard_position] = last;
            table->rows[last].wildcard_position = row->wildcard_position;
            wildcards->generation++;

            row->filter = NULL;
        }
    }

    return 0;
}

SubscriberRow *subscribers_get(SubscriberTable *table, uint32_t slot,
                               topic_id id) {
    if (slot >= table->row_count || table->rows[slot].id != id ||
        table->rows[slot].count == 0)
        return NULL;

    return &table->rows[slot];
}

const SlotList *subscribers_match(SubscriberTable *table, uint32_t slot,
                                  topic_id id, const char *name,
                                  size_t length) {
    SlotList *matches = &table->late_matches;

    // most common case, do not grow the rows for nothing
    if (table->wildcards.count == 0) {
        matches->count = 0;
        return matches;
    }

    if (reserve_row(table, slot) < 0)
        return NULL;

    SubscriberRow *row = &table->rows[slot];

    // if somebody is subscribed to the new topic of this slot, leave it alone
    if (row->id == id || row->count == 0) {
        claim_row(row, id);
        matches = &row->matches;

        if (matches->generation == table->wildcards.generation)
            return matches;
    }

    matches->count = 0;
    matches->generation = 0;

    for (uint32_t i = 0; i < table->wildcards.count; i++) {
        uint32_t wildcard = table->wildcards.slots[i];

        if (topic_matches(table->rows[wildcard].filter, name, length) &&
            append_slot(matches, wildcard) < 0)
            return NULL;
    }

    matches->generation = table->wildcards.generation;
    return matches;
}

void subscribers_free(SubscriberTable *table) {
    for (uint32_t i = 0; i < table->row_count; i++) {
        free(table->rows[i].subscribers);
        free(table->rows[i].matches.slots);
    }

    free(table->rows);
    free(table->wildcards.slots);
    free(table->late_matches.slots);
    memset(table, 0, sizeof(*table));
}
