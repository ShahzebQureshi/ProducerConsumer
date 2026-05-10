#ifndef THREADS_H
#define THREADS_H

#include "common.h"

void *producer_thread(void *arg);
void *consumer_thread(void *arg);

#endif
