#ifndef XIYA_KERNEL_BUDGET_H
#define XIYA_KERNEL_BUDGET_H

#include "cache.h"
#include <xiya/bus/bus_broker.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdint.h>

/* 分片额度可跨执行线程归还。预算对象独立于 Reactor 池，停机排空后才销毁。 */
typedef struct {
    _Alignas(XB_CACHE_LINE) atomic_size_t available;
} xb_credit;

typedef struct {
    xb_credit credit[XBUS_BROKER_MAX_REACTORS];
    _Alignas(XB_CACHE_LINE) pthread_mutex_t lock;
    unsigned count;
    size_t limit;
    atomic_uint_fast64_t refills, collects, release_slows;
} xb_budget;

int xb_budget_init(xb_budget *b, size_t limit);
void xb_budget_destroy(xb_budget *b);
void xb_budget_repartition(xb_budget *b, unsigned count);
size_t xb_budget_used(xb_budget *b);
int xb_budget_reserve(xb_budget *b, unsigned index, size_t len);
void xb_budget_release(xb_budget *b, unsigned index, size_t len);

#endif
