#include "../include/common.h"
#include "../include/buffer.h"
#include "../include/threads.h"

FILE           *g_logfile     = NULL;
struct timeval  g_start_time  = {0, 0};
volatile int    g_stop        = 0;
int             g_total_items = 0;
pthread_mutex_t g_log_mutex   = PTHREAD_MUTEX_INITIALIZER;

long elapsed_us(void) { return 0; }
void log_event(const char *r, int id, const char *a, int v, int c, int s)
{
    (void)r; (void)id; (void)a; (void)v; (void)c; (void)s;
}

typedef struct { int pass; const char *name; } test_result_t;
static int tests_run = 0, tests_passed = 0;

#define RUN_TEST(fn) do { \
    test_result_t r = fn(); \
    tests_run++; \
    if (r.pass) { tests_passed++; printf("  [PASS] %s\n", r.name); } \
    else        { printf("  [FAIL] %s\n", r.name); } \
} while(0)

typedef struct { int producers; int consumers; int buf_size; int items_each; int use_monitor; } run_cfg_t;

static long run_scenario(run_cfg_t cfg)
{
    gettimeofday(&g_start_time, NULL);
    g_total_items = cfg.producers * cfg.items_each;
    g_stop        = 0;
    srand(42);

    shared_buffer_t  sbuf;
    monitor_buffer_t mbuf;

    if (cfg.use_monitor) monitor_init(&mbuf, cfg.buf_size);
    else                 buffer_init(&sbuf,  cfg.buf_size);

    pthread_t    ptid[MAX_THREADS], ctid[MAX_THREADS];
    thread_arg_t pargs[MAX_THREADS], cargs[MAX_THREADS];

    for (int i = 0; i < cfg.producers; i++)
        pargs[i] = (thread_arg_t){ .id=i+1, .items_to_process=cfg.items_each,
                                   .buf=cfg.use_monitor?NULL:&sbuf,
                                   .mbuf=cfg.use_monitor?&mbuf:NULL,
                                   .use_monitor=cfg.use_monitor };
    for (int i = 0; i < cfg.consumers; i++)
        cargs[i] = (thread_arg_t){ .id=i+1, .items_to_process=0,
                                   .buf=cfg.use_monitor?NULL:&sbuf,
                                   .mbuf=cfg.use_monitor?&mbuf:NULL,
                                   .use_monitor=cfg.use_monitor };

    for (int i = 0; i < cfg.consumers; i++) pthread_create(&ctid[i], NULL, consumer_thread, &cargs[i]);
    for (int i = 0; i < cfg.producers; i++) pthread_create(&ptid[i], NULL, producer_thread, &pargs[i]);
    for (int i = 0; i < cfg.producers; i++) pthread_join(ptid[i], NULL);

    g_stop = 1;
    if (cfg.use_monitor) pthread_cond_broadcast(&mbuf.not_empty);

    for (int i = 0; i < cfg.consumers; i++) pthread_join(ctid[i], NULL);

    long consumed = cfg.use_monitor ? mbuf.total_consumed : sbuf.total_consumed;

    if (cfg.use_monitor) monitor_destroy(&mbuf);
    else                 buffer_destroy(&sbuf);

    return consumed;
}

static test_result_t test_basic_semaphore(void)    { long c = run_scenario((run_cfg_t){3,3,8,10,0}); return (test_result_t){ c==30, "Semaphore: 3P 3C buf=8 items=30" }; }
static test_result_t test_single_prod_cons(void)   { long c = run_scenario((run_cfg_t){1,1,4,15,0}); return (test_result_t){ c==15, "Semaphore: 1P 1C buf=4 items=15" }; }
static test_result_t test_more_producers(void)     { long c = run_scenario((run_cfg_t){6,2,8,5,0});  return (test_result_t){ c==30, "Semaphore: 6P 2C buf=8 items=30" }; }
static test_result_t test_more_consumers(void)     { long c = run_scenario((run_cfg_t){2,6,8,10,0}); return (test_result_t){ c==20, "Semaphore: 2P 6C buf=8 items=20" }; }
static test_result_t test_small_buffer(void)       { long c = run_scenario((run_cfg_t){4,4,2,8,0});  return (test_result_t){ c==32, "Semaphore: 4P 4C buf=2 items=32" }; }
static test_result_t test_large_buffer(void)       { long c = run_scenario((run_cfg_t){2,2,32,20,0});return (test_result_t){ c==40, "Semaphore: 2P 2C buf=32 items=40" }; }
static test_result_t test_monitor_basic(void)      { long c = run_scenario((run_cfg_t){3,3,8,10,1}); return (test_result_t){ c==30, "Monitor:   3P 3C buf=8 items=30" }; }
static test_result_t test_monitor_tight(void)      { long c = run_scenario((run_cfg_t){4,4,2,8,1});  return (test_result_t){ c==32, "Monitor:   4P 4C buf=2 items=32" }; }
static test_result_t test_high_contention(void)    { long c = run_scenario((run_cfg_t){8,8,4,5,0});  return (test_result_t){ c==40, "Semaphore: 8P 8C buf=4 items=40" }; }
static test_result_t test_single_item_buffer(void) { long c = run_scenario((run_cfg_t){2,2,2,10,0}); return (test_result_t){ c==20, "Semaphore: 2P 2C buf=2 items=20" }; }

int main(void)
{
    printf("\nProducer-Consumer Automated Tests\n");
    printf("==================================\n\n");

    RUN_TEST(test_basic_semaphore);
    RUN_TEST(test_single_prod_cons);
    RUN_TEST(test_more_producers);
    RUN_TEST(test_more_consumers);
    RUN_TEST(test_small_buffer);
    RUN_TEST(test_large_buffer);
    RUN_TEST(test_monitor_basic);
    RUN_TEST(test_monitor_tight);
    RUN_TEST(test_high_contention);
    RUN_TEST(test_single_item_buffer);

    printf("\nResults: %d/%d passed\n", tests_passed, tests_run);

    if (tests_passed == tests_run)
        printf("All tests passed.\n\n");
    else
        printf("Some tests failed.\n\n");

    return (tests_passed == tests_run) ? 0 : 1;
}
