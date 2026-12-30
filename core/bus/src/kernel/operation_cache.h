#ifndef XIYA_KERNEL_OPERATION_CACHE_H
#define XIYA_KERNEL_OPERATION_CACHE_H

#include "kernel_limits.h"
#include <pthread.h>

typedef struct xb_operation_cache {
    pthread_mutex_t mu;
    struct xb_operation_entry *head, *tail;
    /* 原链表维持淘汰顺序。首次去重时才分配按业务键索引的桶。 */
    struct xb_operation_entry **buckets, *active;
    size_t count;
    size_t in_flight;
    size_t bytes;
    long long oldest_completed_at; /* 最早完成时间的下界，只有存在完成项时才使用 */
} xb_operation_cache;

/* cache 随 channel 清零并初始化互斥锁。prepare 返回 1 时直接发送 cached，不调用 handler。 */
int xb_operation_prepare(xb_operation_cache *cache, const xbus_message *in, xbus_message *cached);
void xb_operation_complete(xb_operation_cache *cache, const xbus_message *reply);
void xb_operation_expire(xb_operation_cache *cache, long long now);
void xb_operation_clear(xb_operation_cache *cache);
void xb_operation_cancel(xb_operation_cache *cache, uint64_t req_id);
typedef struct xb_operation_stats {
    uint64_t lookups, hits, evictions, rejected;
    size_t bytes;
} xb_operation_stats;
xb_operation_stats xb_operation_stats_get(void);
uint64_t xb_reconnect_count(void);

#endif
