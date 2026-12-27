/* 单线程基准。只计时 xb_conn_cleanup，不包含建连、准备请求或关闭 fd。 */
#include "bus_internal.h"
#include <stdio.h>
#include <stdlib.h>
#include <time.h>

enum { SHARDS = 4, WARMUP = 20, SAMPLES = 501 };
#define CHECK(x) do { if (!(x)) { fprintf(stderr, "%d: %s\n", __LINE__, #x); abort(); } } while (0)

static long long now_ns(void) {
#ifdef __APPLE__
    return (long long)clock_gettime_nsec_np(CLOCK_UPTIME_RAW);
#else
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return ts.tv_sec * 1000000000LL + ts.tv_nsec;
#endif
}

static int compare_ns(const void *a, const void *b) {
    long long x = *(const long long *)a, y = *(const long long *)b;
    return (x > y) - (x < y);
}

static void measure(unsigned unrelated, unsigned relevant) {
    xbus_broker *b = xbus_broker_create();
    CHECK(b && xbus_broker_set_reactors(b, SHARDS) == XBUS_OK);
    xb_conn caller = {.broker = b, .hot_slot = -1, .owner = b->reactors, .opened = 1, .name = "probe"};
    xb_conn other = {.broker = b, .hot_slot = -1, .owner = b->reactors};
    xb_conn target = {.broker = b, .hot_slot = -1, .owner = b->reactors};
    caller.async_routes = calloc(64 * SHARDS, sizeof(*caller.async_routes));
    CHECK(caller.async_routes);
    long long samples[SAMPLES];

    /* 不启动 Reactor，所有分片均由当前线程独占。无关请求跨采样保留。 */
    for (unsigned i = 0; i < unrelated; ++i)
        CHECK(xb_pending_put(&b->reactors[i % SHARDS], &other, i, &target, XB_TIMEOUT_INFINITE));
    for (unsigned round = 0; round < WARMUP + SAMPLES; ++round) {
        caller.detached = 0;
        for (unsigned i = 0; i < relevant; ++i)
            CHECK(xb_pending_put(&b->reactors[i % SHARDS], &caller, i + 1, &target, XB_TIMEOUT_INFINITE));
        long long start = now_ns();
        xb_conn_cleanup(b, &caller);
        long long elapsed = now_ns() - start;
        if (round >= WARMUP) samples[round - WARMUP] = elapsed;
        for (unsigned i = 0; i < SHARDS; ++i) CHECK(b->reactors[i].slots.live == unrelated / SHARDS);
    }
    qsort(samples, SAMPLES, sizeof(*samples), compare_ns);
    printf("%u,%u,%lld,%lld\n", unrelated, relevant, samples[SAMPLES / 2], samples[SAMPLES * 95 / 100]);
    free(caller.async_routes);
    xbus_broker_destroy(b);
}

int main(void) {
    puts("unrelated,relevant,p50_ns,p95_ns");
    measure(0, 0);
    measure(4, 0);
    measure(4, 4);
    measure(4096, 4);
    measure(4096, 256);
    return 0;
}
