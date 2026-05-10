#include "common.h"
#include "buffer.h"
#include "threads.h"
#include "visualizer.h"

int main(int argc, char *argv[])
{
    int num_producers = DEFAULT_PRODUCERS;
    int num_consumers = DEFAULT_CONSUMERS;
    int buf_size      = DEFAULT_BUFFER_SIZE;
    int items_each    = DEFAULT_ITEMS;
    int use_monitor   = 0;
    int visualize_on  = 0;
    int resize_to     = 0;

    int opt;
    while ((opt = getopt(argc, argv, "p:c:b:n:r:mvh")) != -1) {
        switch (opt) {
            case 'p': num_producers = atoi(optarg); break;
            case 'c': num_consumers = atoi(optarg); break;
            case 'b': buf_size      = atoi(optarg); break;
            case 'n': items_each    = atoi(optarg); break;
            case 'r': resize_to     = atoi(optarg); break;
            case 'm': use_monitor   = 1;            break;
            case 'v': visualize_on  = 1;            break;
            case 'h':
                printf("Usage: %s [-p producers] [-c consumers] [-b bufsize] [-n items] [-r newsize] [-m] [-v]\n", argv[0]);
                printf("  -p N   number of producer threads (default %d)\n", DEFAULT_PRODUCERS);
                printf("  -c N   number of consumer threads (default %d)\n", DEFAULT_CONSUMERS);
                printf("  -b N   buffer size (default %d)\n", DEFAULT_BUFFER_SIZE);
                printf("  -n N   items each producer will produce (default %d)\n", DEFAULT_ITEMS);
                printf("  -r N   resize buffer to N after half the items are produced\n");
                printf("  -m     use monitor (condition variable) variant\n");
                printf("  -v     show buffer state after each produce/consume event\n");
                return 0;
            default:
                fprintf(stderr, "Usage: %s [-p producers] [-c consumers] [-b bufsize] [-n items] [-r newsize] [-m] [-v]\n", argv[0]);
                return 1;
        }
    }

    if (num_producers < 1 || num_producers > MAX_THREADS) { fprintf(stderr, "producers must be 1-%d\n", MAX_THREADS); return 1; }
    if (num_consumers < 1 || num_consumers > MAX_THREADS) { fprintf(stderr, "consumers must be 1-%d\n", MAX_THREADS); return 1; }
    if (buf_size < MIN_BUFFER_SIZE || buf_size > MAX_BUFFER_SIZE) { fprintf(stderr, "buffer size must be %d-%d\n", MIN_BUFFER_SIZE, MAX_BUFFER_SIZE); return 1; }

    gettimeofday(&g_start_time, NULL);
    g_total_items = num_producers * items_each;
    g_stop        = 0;
    g_visualize   = visualize_on;
    srand((unsigned)time(NULL));

    g_logfile = fopen(LOG_FILE, "w");
    if (!g_logfile) { perror("fopen log"); return 1; }

    printf("\nMode      : %s\n", use_monitor ? "Monitor (condition variables)" : "Semaphore + Mutex");
    printf("Producers : %d\n", num_producers);
    printf("Consumers : %d\n", num_consumers);
    printf("Buffer    : %d slots\n", buf_size);
    printf("Total items: %d\n", g_total_items);
    if (resize_to)
        printf("Resize to : %d slots (after half items produced)\n", resize_to);
    printf("\n");

    shared_buffer_t  sbuf;
    monitor_buffer_t mbuf;

    if (use_monitor) {
        if (monitor_init(&mbuf, buf_size) != 0) { fprintf(stderr, "monitor_init failed\n"); return 1; }
    } else {
        if (buffer_init(&sbuf, buf_size) != 0) { fprintf(stderr, "buffer_init failed\n"); return 1; }
    }

    /* store buf pointer globally so log_event can call visualize */
    g_sbuf = use_monitor ? NULL : &sbuf;

    pthread_t    prod_tid[MAX_THREADS], cons_tid[MAX_THREADS];
    thread_arg_t prod_args[MAX_THREADS], cons_args[MAX_THREADS];

    for (int i = 0; i < num_producers; i++) {
        prod_args[i] = (thread_arg_t){
            .id               = i + 1,
            .items_to_process = items_each,
            .buf              = use_monitor ? NULL : &sbuf,
            .mbuf             = use_monitor ? &mbuf : NULL,
            .use_monitor      = use_monitor
        };
    }
    for (int i = 0; i < num_consumers; i++) {
        cons_args[i] = (thread_arg_t){
            .id               = i + 1,
            .items_to_process = 0,
            .buf              = use_monitor ? NULL : &sbuf,
            .mbuf             = use_monitor ? &mbuf : NULL,
            .use_monitor      = use_monitor
        };
    }

    printf("Starting threads...\n\n");

    for (int i = 0; i < num_consumers; i++)
        pthread_create(&cons_tid[i], NULL, consumer_thread, &cons_args[i]);
    for (int i = 0; i < num_producers; i++)
        pthread_create(&prod_tid[i], NULL, producer_thread, &prod_args[i]);

    /*
     * Dynamic resize: wait until half the total items are produced,
     * then resize the buffer. Only works in semaphore mode since
     * monitor mode uses its own internal mutex differently.
     */
    if (resize_to && !use_monitor) {
        int half = g_total_items / 2;
        while (1) {
            pthread_mutex_lock(&sbuf.mutex);
            long prod = sbuf.total_produced;
            pthread_mutex_unlock(&sbuf.mutex);
            if (prod >= half) break;
            usleep(50000);
        }
        printf("\n[resize] Half items produced (%d). Resizing buffer %d -> %d...\n",
               half, buf_size, resize_to);
        buffer_resize(&sbuf, resize_to);
    }

    for (int i = 0; i < num_producers; i++)
        pthread_join(prod_tid[i], NULL);

    g_stop = 1;

    if (use_monitor)
        pthread_cond_broadcast(&mbuf.not_empty);

    for (int i = 0; i < num_consumers; i++)
        pthread_join(cons_tid[i], NULL);

    long produced, consumed;
    if (use_monitor) {
        produced = mbuf.total_produced;
        consumed = mbuf.total_consumed;
    } else {
        produced = sbuf.total_produced;
        consumed = sbuf.total_consumed;
    }

    long elapsed_ms = elapsed_us() / 1000;

    printf("\n--- Final Statistics ---\n");
    printf("Total produced : %ld\n", produced);
    printf("Total consumed : %ld\n", consumed);
    printf("Wall time      : %ld ms\n", elapsed_ms);

    if (produced == consumed)
        printf("Result: OK - no items lost\n");
    else
        printf("Result: MISMATCH - produced=%ld consumed=%ld\n", produced, consumed);

    if (use_monitor) monitor_destroy(&mbuf);
    else             buffer_destroy(&sbuf);

    if (g_logfile) fclose(g_logfile);
    printf("\nLog written to: %s\n\n", LOG_FILE);
    return 0;
}
