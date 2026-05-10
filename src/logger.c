#include "common.h"
#include "visualizer.h"

FILE            *g_logfile      = NULL;
struct timeval   g_start_time   = {0, 0};
volatile int     g_stop         = 0;
int              g_total_items  = 0;
pthread_mutex_t  g_log_mutex    = PTHREAD_MUTEX_INITIALIZER;
int              g_visualize    = 0;
shared_buffer_t *g_sbuf         = NULL;

long elapsed_us(void)
{
    struct timeval now;
    gettimeofday(&now, NULL);
    return (long)(now.tv_sec  - g_start_time.tv_sec)  * 1000000L
         + (long)(now.tv_usec - g_start_time.tv_usec);
}

void log_event(const char *role, int id, const char *action,
               int value, int buf_count, int buf_size)
{
    long us = elapsed_us();

    pthread_mutex_lock(&g_log_mutex);

    printf("[+%7ldus] %-10s id=%-2d  %-12s  val=%-6d  buf=%d/%d\n",
           us, role, id, action, value, buf_count, buf_size);

    if (g_visualize && g_sbuf)
        visualize(g_sbuf);

    fflush(stdout);

    if (g_logfile) {
        fprintf(g_logfile,
                "[+%7ldus] %-10s id=%-2d  %-12s  val=%-6d  buf=%d/%d\n",
                us, role, id, action, value, buf_count, buf_size);
        fflush(g_logfile);
    }

    pthread_mutex_unlock(&g_log_mutex);
}
