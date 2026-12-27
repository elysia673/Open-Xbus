#include "budget.h"

/* 各分片可用额度之和 + 数据帧积压 = 全局上限。
 * 额度可以跨分片流动。归还给执行出队的线程，无需写入生产者的缓存行。
 * 快路径只 CAS 本地数值，不发布帧内容（队列由 qlock 保护）。 */
#define XB_CREDIT_FROZEN SIZE_MAX

int xb_budget_init(xb_budget *b, size_t limit) {
    if (limit == XB_CREDIT_FROZEN || pthread_mutex_init(&b->lock, NULL)) return -1;
    b->count = 1;
    b->limit = limit;
    for (unsigned i = 0; i < XBUS_BROKER_MAX_REACTORS; ++i)
        atomic_init(&b->credit[i].available, i == 0 ? limit : 0);
    atomic_init(&b->refills, 0);
    atomic_init(&b->collects, 0);
    atomic_init(&b->release_slows, 0);
    return 0;
}

void xb_budget_destroy(xb_budget *b) {
    pthread_mutex_destroy(&b->lock);
}

/* 调拨及精确快照串行化。冻结后快路径 CAS 必定失败，转入同一把锁重新判断。
 * lock 是末级锁，持有期间不能再取连接锁、进入分片或执行 I/O。 */
static size_t credit_freeze(atomic_size_t *credit) {
    return atomic_exchange_explicit(credit, XB_CREDIT_FROZEN, memory_order_relaxed);
}

static void credit_thaw(atomic_size_t *credit, size_t value) {
    atomic_store_explicit(credit, value, memory_order_relaxed);
}

/* 最后一个分片冻结时得到一致快照。停机时 Reactor 数组先于连接释放，
 * 所以始终遍历 Broker 的固定额度槽，未启用的槽余额为零。 */
static size_t credit_freeze_all(xb_budget *b, size_t *local) {
    size_t available = 0;
    pthread_mutex_lock(&b->lock);
    for (unsigned i = 0; i < XBUS_BROKER_MAX_REACTORS; ++i) {
        local[i] = credit_freeze(&b->credit[i].available);
        available += local[i];
    }
    return available;
}

static void credit_thaw_all(xb_budget *b, const size_t *local) {
    for (unsigned i = 0; i < XBUS_BROKER_MAX_REACTORS; ++i)
        credit_thaw(&b->credit[i].available, local[i]);
    pthread_mutex_unlock(&b->lock);
}

static void credit_split(size_t *local, size_t available, unsigned count) {
    size_t share = available / count, remainder = available % count;
    for (unsigned i = 0; i < XBUS_BROKER_MAX_REACTORS; ++i)
        local[i] = i < count ? share + (i < remainder) : 0;
}

/* 只在新 Reactor 池成功建立后调用，改变分片数不能重置已占用的预算。 */
void xb_budget_repartition(xb_budget *b, unsigned count) {
    if (!count || count > XBUS_BROKER_MAX_REACTORS) return;
    size_t local[XBUS_BROKER_MAX_REACTORS];
    size_t available = credit_freeze_all(b, local);
    b->count = count;
    credit_split(local, available, count);
    credit_thaw_all(b, local);
}

size_t xb_budget_used(xb_budget *b) {
    size_t local[XBUS_BROKER_MAX_REACTORS];
    size_t available = credit_freeze_all(b, local);
    credit_thaw_all(b, local);
    return b->limit - available;
}

int xb_budget_reserve(xb_budget *b, unsigned index, size_t len) {
    atomic_size_t *credit = &b->credit[index].available;
    size_t cur = atomic_load_explicit(credit, memory_order_relaxed);
    while (cur != XB_CREDIT_FROZEN && cur >= len) {
        if (atomic_compare_exchange_weak_explicit(credit, &cur, cur - len,
                                                  memory_order_relaxed, memory_order_relaxed))
            return 1;
    }

    size_t local[XBUS_BROKER_MAX_REACTORS];
    size_t available = credit_freeze_all(b, local);
    if (local[index] >= len) {
        /* 等待快照或其他线程调拨期间，本分片可能已经有足够余额。 */
        local[index] -= len;
    } else if (available >= len) {
        /* 先扣整帧，再均分所有剩余额度，避免按帧补差，让其他分片保留余量。
         * 总量不足时保持各分片余额不变。 */
        credit_split(local, available - len, b->count);
        atomic_fetch_add_explicit(&b->collects, 1, memory_order_relaxed);
        atomic_fetch_add_explicit(&b->refills, 1, memory_order_relaxed);
    }
    credit_thaw_all(b, local);
    return available >= len;
}

void xb_budget_release(xb_budget *b, unsigned index, size_t len) {
    atomic_size_t *credit = &b->credit[index].available;
    size_t cur = atomic_load_explicit(credit, memory_order_relaxed);
    while (cur != XB_CREDIT_FROZEN) {
        if (atomic_compare_exchange_weak_explicit(credit, &cur, cur + len,
                                                  memory_order_relaxed, memory_order_relaxed))
            return;
    }

    /* 只有撞上冻结才进慢路径。等待解冻后仍可能有快速归还并发发生。 */
    pthread_mutex_lock(&b->lock);
    atomic_fetch_add_explicit(&b->release_slows, 1, memory_order_relaxed);
    atomic_fetch_add_explicit(credit, len, memory_order_relaxed);
    pthread_mutex_unlock(&b->lock);
}
