#include "common.h"
#include "buffer.h"
#include "threads.h"

void *producer_thread(void *arg)
{
    thread_arg_t *targ = (thread_arg_t *)arg;
    int           id   = targ->id;
    int           n    = targ->items_to_process;

    for (int i = 0; i < n && !g_stop; i++) {
        usleep((rand() % 80 + 20) * 1000);

        item_t item = {
            .value        = id * 1000 + i,
            .producer_id  = id,
            .timestamp_us = 0
        };

        if (targ->use_monitor)
            monitor_produce(targ->mbuf, item);
        else
            buffer_produce(targ->buf, item);
    }

    printf("[P%d] done producing %d items.\n", id, n);
    return NULL;
}

void *consumer_thread(void *arg)
{
    thread_arg_t *targ = (thread_arg_t *)arg;
    int           id   = targ->id;

    while (1) {
        item_t item;

        if (targ->use_monitor) {
            pthread_mutex_lock(&targ->mbuf->lock);
            while (targ->mbuf->count == 0) {
                if (g_stop) { pthread_mutex_unlock(&targ->mbuf->lock); goto done; }
                pthread_cond_wait(&targ->mbuf->not_empty, &targ->mbuf->lock);
            }
            item                    = targ->mbuf->data[targ->mbuf->head];
            targ->mbuf->head        = (targ->mbuf->head + 1) % targ->mbuf->size;
            targ->mbuf->count--;
            targ->mbuf->total_consumed++;
            int cur_m = targ->mbuf->count;
            pthread_cond_signal(&targ->mbuf->not_full);
            pthread_mutex_unlock(&targ->mbuf->lock);
            log_event("CONSUMER", item.producer_id, "CONSUMED(M)", item.value, cur_m, targ->mbuf->size);
        } else {
            while (sem_trywait(&targ->buf->full_sem) != 0) {
                if (g_stop) {
                    pthread_mutex_lock(&targ->buf->mutex);
                    int remaining = targ->buf->count;
                    pthread_mutex_unlock(&targ->buf->mutex);
                    if (remaining == 0) goto done;
                }
                usleep(200);
            }

            pthread_mutex_lock(&targ->buf->mutex);
            item                   = targ->buf->data[targ->buf->head];
            targ->buf->head        = (targ->buf->head + 1) % targ->buf->size;
            targ->buf->count--;
            targ->buf->total_consumed++;
            int cur = targ->buf->count;
            pthread_mutex_unlock(&targ->buf->mutex);

            sem_post(&targ->buf->empty_sem);
            log_event("CONSUMER", item.producer_id, "CONSUMED", item.value, cur, targ->buf->size);
        }

        usleep((rand() % 30 + 5) * 1000);
    }

done:
    printf("[C%d] done consuming.\n", id);
    return NULL;
}
