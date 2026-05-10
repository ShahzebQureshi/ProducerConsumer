#ifndef COMMON_H
#define COMMON_H

#define _POSIX_C_SOURCE 200809L
#define _XOPEN_SOURCE   600

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <pthread.h>
#include <semaphore.h>
#include <time.h>
#include <stdint.h>
#include <errno.h>
#include <stdarg.h>
#include <signal.h>
#include <sys/time.h>

#define DEFAULT_BUFFER_SIZE     8
#define MAX_BUFFER_SIZE         64
#define MIN_BUFFER_SIZE         2
#define DEFAULT_PRODUCERS       3
#define DEFAULT_CONSUMERS       3
#define DEFAULT_ITEMS           20
#define MAX_THREADS             16

typedef struct {
    int    value;
    int    producer_id;
    long   timestamp_us;
} item_t;

typedef struct {
    item_t  *data;
    int      size;
    int      head;
    int      tail;
    int      count;

    sem_t           empty_sem;
    sem_t           full_sem;
    pthread_mutex_t mutex;

    pthread_mutex_t ticket_mutex;
    int             next_ticket;
    int             now_serving;

    long total_produced;
    long total_consumed;
} shared_buffer_t;

typedef struct {
    item_t          *data;
    int              size;
    int              head;
    int              tail;
    int              count;

    pthread_mutex_t  lock;
    pthread_cond_t   not_full;
    pthread_cond_t   not_empty;

    long total_produced;
    long total_consumed;
} monitor_buffer_t;

typedef struct {
    int              id;
    int              items_to_process;
    shared_buffer_t *buf;
    monitor_buffer_t*mbuf;
    int              use_monitor;
} thread_arg_t;

#define LOG_FILE "logs/activity.log"

extern FILE            *g_logfile;
extern struct timeval   g_start_time;
extern volatile int     g_stop;
extern int              g_total_items;
extern pthread_mutex_t  g_log_mutex;
extern int              g_visualize;
extern shared_buffer_t *g_sbuf;

void log_event(const char *role, int id, const char *action, int value, int buf_count, int buf_size);
long elapsed_us(void);

#endif
