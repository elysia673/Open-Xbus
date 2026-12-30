#ifndef XIYA_KERNEL_RESOURCE_H
#define XIYA_KERNEL_RESOURCE_H

#include "broker_internal.h"

/* 每个令牌使用 1000 个单位，避免低速请求被高频轮询抹去小数部分。
 * 操作发生在调用方的读线程，跨分片借槽也只在最终准入时扣一次。 */
static inline int xb_rate_take(struct xb_rate_bucket *bucket, uint32_t mid,
                               unsigned rate, unsigned burst, long long now) {
    uint32_t capacity = (burst ? burst : rate) * 1000u;
    if (bucket->mid != mid) {
        *bucket = (struct xb_rate_bucket){mid, capacity, now};
    } else if (now > bucket->last_ms) {
        uint64_t elapsed = now - bucket->last_ms;
        uint64_t credit = elapsed >= capacity ? capacity : elapsed * rate;
        uint64_t total = bucket->milli_tokens + credit;
        bucket->milli_tokens = total < capacity ? (uint32_t)total : capacity;
        bucket->last_ms = now;
    }
    if (bucket->milli_tokens < 1000) return 0;
    bucket->milli_tokens -= 1000;
    return 1;
}

/* 只在设置限额时跨分片竞争计数。对象存活由分片访问保证。 */
static inline int xb_quota_take(atomic_uint *used, unsigned limit) {
    if (!limit) return 1;
    unsigned n = atomic_load_explicit(used, memory_order_relaxed);
    while (n < limit) {
        if (atomic_compare_exchange_weak_explicit(used, &n, n + 1,
                memory_order_relaxed, memory_order_relaxed)) return 1;
    }
    return 0;
}

static inline void xb_quota_return(atomic_uint *used, unsigned limit) {
    if (!limit) return;
    unsigned prior = atomic_fetch_sub_explicit(used, 1, memory_order_relaxed);
    assert(prior);
    (void)prior;
}

static inline int xb_out_reserve(xbus_broker *b, unsigned index, size_t len) {
    return xb_budget_reserve(&b->out_budget, index, len);
}
static inline void xb_out_release(xbus_broker *b, unsigned index, size_t len) {
    xb_budget_release(&b->out_budget, index, len);
}
static inline size_t xb_out_backlog_bytes(xbus_broker *b) {
    return xb_budget_used(&b->out_budget);
}

#endif
