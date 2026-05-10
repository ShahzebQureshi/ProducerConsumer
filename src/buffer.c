#include "common.h"
#include "buffer.h"

int buffer_init(shared_buffer_t *buf, int size)
{
    if (size < MIN_BUFFER_SIZE || size > MAX_BUFFER_SIZE) return -1;

    buf->data = calloc(size, sizeof(item_t));
    if (!buf->data) return -1;

    buf->size            = size;
    buf->head            = 0;
    buf->tail            = 0;
    buf->count           = 0;
    buf->total_produced  = 0;
    buf->total_consumed  = 0;
    buf->next_ticket     = 0;
    buf->now_serving     = 0;

    sem_init(&buf->empty_sem, 0, size);
    sem_init(&buf->full_sem,  0, 0);
    pthread_mutex_init(&buf->mutex,        NULL);
    pthread_mutex_init(&buf->ticket_mutex, NULL);

    return 0;
}

void buffer_destroy(shared_buffer_t *buf)
{
    sem_destroy(&buf->empty_sem);
    sem_destroy(&buf->full_sem);
    pthread_mutex_destroy(&buf->mutex);
    pthread_mutex_destroy(&buf->ticket_mutex);
    free(buf->data);
}

int buffer_produce(shared_buffer_t *buf, item_t item)
{
    pthread_mutex_lock(&buf->ticket_mutex);
    int my_ticket = buf->next_ticket++;
    pthread_mutex_unlock(&buf->ticket_mutex);

    sem_wait(&buf->empty_sem);

    while (1) {
        pthread_mutex_lock(&buf->ticket_mutex);
        if (buf->now_serving == my_ticket) {
            pthread_mutex_unlock(&buf->ticket_mutex);
            break;
        }
        pthread_mutex_unlock(&buf->ticket_mutex);
        usleep(100);
    }

    pthread_mutex_lock(&buf->mutex);

    item.timestamp_us        = elapsed_us();
    buf->data[buf->tail]     = item;
    buf->tail                = (buf->tail + 1) % buf->size;
    buf->count++;
    buf->total_produced++;
    int cur_count = buf->count;

    pthread_mutex_unlock(&buf->mutex);

    pthread_mutex_lock(&buf->ticket_mutex);
    buf->now_serving++;
    pthread_mutex_unlock(&buf->ticket_mutex);

    sem_post(&buf->full_sem);

    log_event("PRODUCER", item.producer_id, "PRODUCED", item.value, cur_count, buf->size);
    return 0;
}

int buffer_consume(shared_buffer_t *buf, item_t *out)
{
    sem_wait(&buf->full_sem);

    pthread_mutex_lock(&buf->mutex);

    *out        = buf->data[buf->head];
    buf->head   = (buf->head + 1) % buf->size;
    buf->count--;
    buf->total_consumed++;
    int cur_count = buf->count;

    pthread_mutex_unlock(&buf->mutex);

    sem_post(&buf->empty_sem);

    log_event("CONSUMER", out->producer_id, "CONSUMED", out->value, cur_count, buf->size);
    return 0;
}

int buffer_snapshot(shared_buffer_t *buf, item_t *out, int *count)
{
    pthread_mutex_lock(&buf->mutex);
    *count = buf->count;
    for (int i = 0; i < buf->count; i++)
        out[i] = buf->data[(buf->head + i) % buf->size];
    pthread_mutex_unlock(&buf->mutex);
    return 0;
}

int monitor_init(monitor_buffer_t *mb, int size)
{
    mb->data = calloc(size, sizeof(item_t));
    if (!mb->data) return -1;

    mb->size           = size;
    mb->head           = 0;
    mb->tail           = 0;
    mb->count          = 0;
    mb->total_produced = 0;
    mb->total_consumed = 0;

    pthread_mutex_init(&mb->lock,      NULL);
    pthread_cond_init(&mb->not_full,   NULL);
    pthread_cond_init(&mb->not_empty,  NULL);
    return 0;
}

void monitor_destroy(monitor_buffer_t *mb)
{
    pthread_mutex_destroy(&mb->lock);
    pthread_cond_destroy(&mb->not_full);
    pthread_cond_destroy(&mb->not_empty);
    free(mb->data);
}

int monitor_produce(monitor_buffer_t *mb, item_t item)
{
    pthread_mutex_lock(&mb->lock);

    while (mb->count == mb->size)
        pthread_cond_wait(&mb->not_full, &mb->lock);

    item.timestamp_us      = elapsed_us();
    mb->data[mb->tail]     = item;
    mb->tail               = (mb->tail + 1) % mb->size;
    mb->count++;
    mb->total_produced++;
    int cur = mb->count;

    pthread_cond_signal(&mb->not_empty);
    pthread_mutex_unlock(&mb->lock);

    log_event("PRODUCER", item.producer_id, "PRODUCED(M)", item.value, cur, mb->size);
    return 0;
}

int monitor_consume(monitor_buffer_t *mb, item_t *out)
{
    pthread_mutex_lock(&mb->lock);

    while (mb->count == 0)
        pthread_cond_wait(&mb->not_empty, &mb->lock);

    *out     = mb->data[mb->head];
    mb->head = (mb->head + 1) % mb->size;
    mb->count--;
    mb->total_consumed++;
    int cur = mb->count;

    pthread_cond_signal(&mb->not_full);
    pthread_mutex_unlock(&mb->lock);

    log_event("CONSUMER", out->producer_id, "CONSUMED(M)", out->value, cur, mb->size);
    return 0;
}

/*
 * Dynamic buffer resize.
 * Locks the buffer, copies existing items into a new array of new_size,
 * then swaps in the new array and updates the semaphores.
 * Can only be called when threads are NOT actively producing/consuming
 * (i.e. pause them or call from main between runs).
 */
int buffer_resize(shared_buffer_t *buf, int new_size)
{
    if (new_size < MIN_BUFFER_SIZE || new_size > MAX_BUFFER_SIZE) {
        fprintf(stderr, "resize: size must be %d-%d\n", MIN_BUFFER_SIZE, MAX_BUFFER_SIZE);
        return -1;
    }

    pthread_mutex_lock(&buf->mutex);

    if (buf->count > new_size) {
        fprintf(stderr, "resize: new size %d is smaller than current occupancy %d\n",
                new_size, buf->count);
        pthread_mutex_unlock(&buf->mutex);
        return -1;
    }

    item_t *new_data = calloc(new_size, sizeof(item_t));
    if (!new_data) {
        pthread_mutex_unlock(&buf->mutex);
        return -1;
    }

    /* Copy existing items in order into the new array */
    for (int i = 0; i < buf->count; i++)
        new_data[i] = buf->data[(buf->head + i) % buf->size];

    free(buf->data);
    buf->data = new_data;
    buf->head = 0;
    buf->tail = buf->count;
    buf->size = new_size;

    /* Re-initialise semaphores to reflect new size */
    sem_destroy(&buf->empty_sem);
    sem_destroy(&buf->full_sem);
    sem_init(&buf->empty_sem, 0, new_size - buf->count);
    sem_init(&buf->full_sem,  0, buf->count);

    pthread_mutex_unlock(&buf->mutex);

    printf("[resize] Buffer resized to %d slots.\n", new_size);
    return 0;
}
