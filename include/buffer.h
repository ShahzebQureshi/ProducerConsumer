#ifndef BUFFER_H
#define BUFFER_H

#include "common.h"

int  buffer_init(shared_buffer_t *buf, int size);
void buffer_destroy(shared_buffer_t *buf);
int  buffer_produce(shared_buffer_t *buf, item_t item);
int  buffer_consume(shared_buffer_t *buf, item_t *out);
int  buffer_snapshot(shared_buffer_t *buf, item_t *out, int *count);

int  monitor_init(monitor_buffer_t *mb, int size);
void monitor_destroy(monitor_buffer_t *mb);
int  monitor_produce(monitor_buffer_t *mb, item_t item);
int  monitor_consume(monitor_buffer_t *mb, item_t *out);

#endif

int  buffer_resize(shared_buffer_t *buf, int new_size);
