#ifndef XIYA_KERNEL_STATISTICS_H
#define XIYA_KERNEL_STATISTICS_H

#include "cache.h"
#include <stdatomic.h>
#include <stdint.h>
#include <time.h>

/* 由事务分片独占。延迟桶的上界依次为 1, 2, 4 ... 微秒。 */
enum { XB_LATENCY_BUCKETS = 48 };
typedef struct {
    uint64_t issued, expired, cancelled, disconnected, rejected, cross_replies;
    uint64_t rate_rejected, caller_rejected, module_rejected, queue_expired;
    uint64_t latency[XB_LATENCY_BUCKETS];
} xb_shard_stats;

static inline uint64_t xb_sample_us(void) {
    struct timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
    return (uint64_t)t.tv_sec * 1000000 + t.tv_nsec / 1000;
}

typedef struct {
    _Alignas(XB_CACHE_LINE) atomic_uint_fast64_t requests;
    atomic_uint_fast64_t replies, notifies, errors;
    atomic_uint_fast64_t drops; /* 无目标或 REQUEST/REPLY/控制帧投递失败 */
    atomic_uint_fast64_t notify_drops; /* 有目标但 NOTIFY 投递失败 */
} xb_counters;

_Static_assert(sizeof(xb_counters) == XB_CACHE_LINE, "one counter group per line");

#endif
