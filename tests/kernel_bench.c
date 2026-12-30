#include "bus_internal.h"
#include <stdlib.h>
#include <stdio.h>
#include <time.h>
#include <sched.h>
#define CHECK(x)                                                                                           \
    do {                                                                                                   \
        if (!(x)) {                                                                                        \
            fprintf(stderr, "failed line %d\n", __LINE__);                                                 \
            abort();                                                                                       \
        }                                                                                                  \
    } while (0)

enum { WIDTH = 64, MAX_THREADS = XBUS_BROKER_MAX_REACTORS };
static xb_conn caller[MAX_THREADS], target[MAX_THREADS];
static uint32_t buckets[MAX_THREADS][MAX_THREADS * XB_CALLER_BUCKETS];
static atomic_uint ready, go;
static uint64_t stop[MAX_THREADS];
static int batches;
static uint64_t ns(void) {
    struct timespec ts;
    CHECK(clock_gettime(CLOCK_MONOTONIC, &ts) == 0);
    return (uint64_t)ts.tv_sec * 1000000000 + ts.tv_nsec;
}
static void *worker(void *arg) {
    xb_reactor *r = arg;
    unsigned j = r->index;
    xb_conn *a = &caller[j], *m = &target[j];
    /* 每线程独占一个分片。排除网络、编解码、模块处理和后台维护。 */
    uint64_t keys[WIDTH];
    xbus_message msg = {.kind = XBUS_REQUEST, .dst = m->name, .op = "read"};
    for (int i = -500; i < batches; i++) {
        if (i == 0) {
            atomic_fetch_add(&ready, 1);
            while (!atomic_load(&go)) sched_yield();
        }
        uint64_t seq = (uint64_t)(i + 501) * WIDTH;
        for (int k = 0; k < WIDTH; k++) {
            CHECK(xb_owner_try_enter(&r->access));
            xb_conn *dst = 0;
            uint32_t method = 0;
            CHECK(xb_route_resolve(&r->broker->modules, &msg, 0, &dst, &method) == XBUS_OK && dst == m &&
                  method == 1);
            xb_pending *p = xb_pending_put(r, a, seq + k, dst, 5000);
            CHECK(p);
            keys[k] = p->key;
            xb_owner_leave(&r->access);
        }
        for (int k = 0; k < WIDTH; k++) {
            CHECK(xb_owner_try_enter(&r->access));
            xb_pending *p = xb_pending_get(r, keys[k]);
            CHECK(p && p->target == m && p->caller == a && p->caller_id == seq + k);
            xb_pending_del(r, keys[k]);
            xb_owner_leave(&r->access);
        }
    }
    stop[j] = ns();
    CHECK(!r->slots.live && !a->inflight[j].active_buckets && !m->inflight[j].count);
    for (int k = 0; k < XB_WHEEL_BUCKETS; k++) CHECK(!r->wheel.heads[k]);
    for (int k = 0; k < XB_CALLER_BUCKETS; k++) CHECK(!buckets[j][j * XB_CALLER_BUCKETS + k]);
    return NULL;
}

int main(int argc, char **argv) {
    CHECK(argc == 2 || argc == 3);
    batches = argc == 3 ? atoi(argv[2]) : 50000;
    CHECK(batches > 0 && batches <= 10000000);
    unsigned count = atoi(argv[1]);
    CHECK(count > 0 && count <= MAX_THREADS);
    xbus_broker *b = xbus_broker_create();
    CHECK(b && xbus_broker_set_reactors(b, count) == XBUS_OK);
    pthread_t threads[MAX_THREADS];
    for (unsigned j = 0; j < count; j++) {
        xb_conn *a = &caller[j], *m = &target[j];
        a->owner = m->owner = &b->reactors[j];
        a->broker = m->broker = b;
        a->async_routes = buckets[j];
        snprintf(m->name, sizeof(m->name), "sensor%u", j);
        xb_registration reg;
        CHECK(xb_modules_prepare(&b->modules, m->name, 1, &reg) == XBUS_OK);
        m->mid = reg.mid;
        m->opened = m->ready = 1;
        m->op_count = 1;
        m->verbs = xb_verb_bit("read");
        xb_copy_name(m->ops[0], "read");
        xb_modules_publish(&b->modules, &reg, m);
    }
    for (unsigned j = 0; j < count; j++) CHECK(!pthread_create(&threads[j], NULL, worker, &b->reactors[j]));
    while (atomic_load(&ready) < count) sched_yield();
    uint64_t start = ns(), end = start;
    atomic_store(&go, 1);
    for (unsigned j = 0; j < count; j++) {
        CHECK(!pthread_join(threads[j], NULL));
        if (stop[j] > end) end = stop[j];
    }
    printf("threads,transactions,transactions_per_second\n%u,%llu,%.2f\n", count,
           (unsigned long long)count * WIDTH * batches, 1e9 * count * WIDTH * batches / (end - start));
    xbus_broker_destroy(b);
}
