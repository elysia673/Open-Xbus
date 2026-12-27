/* 固定窗口跨线程投递，消费者持续运行，不含 fd 唤醒、编码或网络 I/O。 */
#include "bus_internal.h"
#include <sched.h>
#include <stdio.h>
#include <stdlib.h>
#include <time.h>

enum { WINDOW = 32, SENDERS = 4, PER_SENDER = 65536 };
typedef struct {
    _Alignas(XB_CACHE_LINE) atomic_uint consumed;
    xb_conn nodes[WINDOW];
} sender;

static sender sources[SENDERS];
static xb_reactor_inbox inbox[SENDERS];
static atomic_uint running, arrived;

static long long now_ns(void) {
    struct timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
    return (long long)t.tv_sec * 1000000000 + t.tv_nsec;
}

static void *produce(void *arg) {
    sender *s = arg;
    atomic_fetch_add(&arrived, 1);
    while (!atomic_load(&running)) sched_yield();
    for (unsigned n = 0; n < PER_SENDER; ++n) {
        while (n - atomic_load_explicit(&s->consumed, memory_order_acquire) >= WINDOW) sched_yield();
        xb_inbox_post(&inbox[s - sources], &s->nodes[n % WINDOW], XB_IO_WRITE);
    }
    return NULL;
}

static void measure(unsigned count) {
    pthread_t threads[SENDERS];
    xb_ready_queue ready = {0};
    atomic_store(&running, 0);
    atomic_store(&arrived, 0);
    for (unsigned i = 0; i < count; ++i) {
        atomic_store(&sources[i].consumed, 0);
        for (unsigned j = 0; j < WINDOW; ++j) sources[i].nodes[j].local_slot = (int)i;
        if (pthread_create(&threads[i], NULL, produce, &sources[i])) abort();
    }
    while (atomic_load(&arrived) != count) sched_yield();
    const long long start = now_ns();
    atomic_store(&running, 1);
    for (unsigned total = 0; total < count * PER_SENDER;) {
        for (unsigned i = 0; i < count; ++i) xb_inbox_collect(&inbox[i], &ready, 0);
        xb_conn *c;
        while ((c = xb_ready_take(&ready))) {
            sender *s = &sources[c->local_slot];
            const unsigned n = atomic_load_explicit(&s->consumed, memory_order_relaxed);
            if (c != &s->nodes[n % WINDOW] || c->events != XB_IO_WRITE) abort();
            c->events = 0;
            atomic_store_explicit(&s->consumed, n + 1, memory_order_release);
            ++total;
        }
    }
    long long elapsed = now_ns() - start;
    for (unsigned i = 0; i < count; ++i) pthread_join(threads[i], NULL);
    printf("%u,%.0f\n", count, 1.e9 * count * PER_SENDER / elapsed);
}

int main(void) {
    puts("senders,events_per_second");
    measure(1);
    measure(SENDERS);
    return 0;
}
