/* 多分片共享一个硬上限。压力下同时调拨、跨线程归还和读取积压快照。 */
#include "bus_internal.h"

#include <stdio.h>
#include <stdlib.h>

#define CHECK(x) do { if (!(x)) { fprintf(stderr, "%d: %s\n", __LINE__, #x); exit(1); } } while (0)
#define N XBUS_BROKER_MAX_REACTORS
#define FRAME (XB_OUT_GLOBAL_MAX_BYTES / N < 8192u ? XB_OUT_GLOBAL_MAX_BYTES / N : 8192u)

typedef struct {
    xbus_broker *broker;
    unsigned index;
} worker;

static void *churn(void *arg) {
    worker *w = arg;
    unsigned i = w->index;
    for (unsigned j = 0; j < 20000; ++j) {
        size_t len = 1 + (j * 2371u + i) % FRAME;
        CHECK(xb_out_reserve(w->broker, i, len));
        xb_out_release(w->broker, (i + 1) % N, len);
    }
    return NULL;
}

static void check_split(xbus_broker *b, size_t total) {
    unsigned n = b->reactor_count;
    for (unsigned i = 0; i < N; ++i) {
        size_t share = i < n ? total / n + (i < total % n) : 0;
        CHECK(atomic_load(&b->out_budget.credit[i].available) == share);
    }
    CHECK(xb_out_backlog_bytes(b) == XB_OUT_GLOBAL_MAX_BYTES - total);
}

static void check_large_frames(xbus_broker *b) {
    /* 32 个 16 KiB 正文加帧头，超过旧版 128 KiB 主动归还上限。 */
    const size_t len = 16384u + 96;
    if (XB_OUT_GLOBAL_MAX_BYTES / b->reactor_count < 32 * len) return;
    for (unsigned round = 0; round < 8; ++round) {
        for (unsigned i = 0; i < 32; ++i) CHECK(xb_out_reserve(b, 0, len));
        CHECK(xb_out_backlog_bytes(b) == 32 * len);
        for (unsigned i = 0; i < 32; ++i) xb_out_release(b, 0, len);
    }
    check_split(b, XB_OUT_GLOBAL_MAX_BYTES);
    xbus_broker_stats stats;
    CHECK(!xbus_broker_stats_get(b, &stats));
    CHECK(!stats.refills && !stats.collects && !stats.release_slows);
}

static void check_borrow(void) {
    xbus_broker *b = xbus_broker_create();
    CHECK(b);
    check_split(b, XB_OUT_GLOBAL_MAX_BYTES);
    check_large_frames(b);
    /* 改变分片数只平分可用余额，不能重复发放在用字节。 */
    CHECK(xb_out_reserve(b, 0, 2));
    CHECK(!xbus_broker_set_reactors(b, 3));
    check_split(b, XB_OUT_GLOBAL_MAX_BYTES - 2);
    xb_out_release(b, 0, 2);
    CHECK(!xbus_broker_set_reactors(b, N));
    check_split(b, XB_OUT_GLOBAL_MAX_BYTES);
    check_large_frames(b);

    size_t share = atomic_load(&b->out_budget.credit[0].available);
    CHECK(xb_out_reserve(b, 0, share));
    CHECK(!xb_out_reserve(b, 0, XB_OUT_GLOBAL_MAX_BYTES - share + 1));
    CHECK(!atomic_load(&b->out_budget.credit[0].available));
    CHECK(xb_out_reserve(b, 0, 1));
    check_split(b, XB_OUT_GLOBAL_MAX_BYTES - share - 1);
    /* 成功借用后下一帧无需逐帧补差，其他分片也仍有可用额度。 */
    for (unsigned i = 0; i < N; ++i) CHECK(xb_out_reserve(b, i, 1));
    for (unsigned i = 0; i < N; ++i) xb_out_release(b, i, 1);
    xb_out_release(b, 1, share + 1);
    CHECK(!xb_out_backlog_bytes(b));
    xbus_broker_stats stats;
    CHECK(!xbus_broker_stats_get(b, &stats));
    CHECK(stats.refills == 1 && stats.collects == 1 && !stats.release_slows);
    CHECK(!xbus_broker_set_reactors(b, 1));
    check_split(b, XB_OUT_GLOBAL_MAX_BYTES);
    xbus_broker_destroy(b);
}

int main(void) {
    check_borrow();
    xbus_broker *b = xbus_broker_create();
    CHECK(b && xbus_broker_set_reactors(b, N) == XBUS_OK);
    for (unsigned i = 0; i < N; ++i) {
        CHECK((uintptr_t)&b->reactors[i] % XB_CACHE_LINE == 0);
        CHECK((uintptr_t)&b->counters[i] % XB_CACHE_LINE == 0);
        CHECK((uintptr_t)&b->out_budget.credit[i] % XB_CACHE_LINE == 0);
        CHECK(xb_out_reserve(b, i, 1));
    }
    /* 每个线程只消费一字节，其余闲置额度必须可被另一个线程用尽。 */
    CHECK(xb_out_backlog_bytes(b) == N);
    CHECK(xb_out_reserve(b, 0, XB_OUT_GLOBAL_MAX_BYTES - N));
    CHECK(!xb_out_reserve(b, 1, 1));
    xb_conn control = {.broker = b, .fd = -1};
    CHECK(!pthread_mutex_init(&control.qlock, NULL));
    CHECK(xb_conn_send_bytes(&control, "x", 1) == XBUS_ERR_UNAVAILABLE);
    CHECK(xb_conn_send_control_line(&control, "{}") == XBUS_OK);
    CHECK(xb_out_backlog_bytes(b) == XB_OUT_GLOBAL_MAX_BYTES);
    xb_conn_discard(&control);
    xb_out_pool_clear(&control);
    pthread_mutex_destroy(&control.qlock);
    CHECK(xb_out_backlog_bytes(b) == XB_OUT_GLOBAL_MAX_BYTES);
    xb_out_release(b, 1, XB_OUT_GLOBAL_MAX_BYTES - N);
    for (unsigned i = 0; i < N; ++i) xb_out_release(b, (i + 1) % N, 1);
    CHECK(!xb_out_backlog_bytes(b));

    /* 剩余容量恰够每线程一帧，任何一次拒绝都是误拒。 */
    size_t held = XB_OUT_GLOBAL_MAX_BYTES - N * FRAME;
    CHECK(xb_out_reserve(b, 0, held));
    pthread_t threads[N];
    worker workers[N];
    for (unsigned i = 0; i < N; ++i) {
        workers[i] = (worker){b, i};
        CHECK(!pthread_create(&threads[i], NULL, churn, &workers[i]));
    }
    for (unsigned j = 0; j < 5000; ++j) {
        size_t backlog = xb_out_backlog_bytes(b);
        CHECK(backlog >= held && backlog <= XB_OUT_GLOBAL_MAX_BYTES);
    }
    for (unsigned i = 0; i < N; ++i) CHECK(!pthread_join(threads[i], NULL));
    CHECK(xb_out_backlog_bytes(b) == held);
    xb_out_release(b, N - 1, held);
    CHECK(!xb_out_backlog_bytes(b));
    xbus_broker_destroy(b);
    return 0;
}
