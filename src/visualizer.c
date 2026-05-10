#include "common.h"
#include "buffer.h"

void visualize(shared_buffer_t *buf)
{
    pthread_mutex_lock(&buf->mutex);
    int count = buf->count;
    int size  = buf->size;
    long produced = buf->total_produced;
    long consumed = buf->total_consumed;
    pthread_mutex_unlock(&buf->mutex);

    printf("  Buffer [");
    for (int i = 0; i < size; i++)
        printf("%s", i < count ? "#" : ".");
    printf("]  %d/%d   produced=%ld  consumed=%ld\n",
           count, size, produced, consumed);
    fflush(stdout);
}
