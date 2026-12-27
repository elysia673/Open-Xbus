#ifndef XIYA_KERNEL_ROUTE_ACCESS_H
#define XIYA_KERNEL_ROUTE_ACCESS_H

#include "cache.h"
#include <sched.h>
#include <stdatomic.h>

/* 每个分片只有一个固定 owner。只有它可以写 active，只有持 Broker
 * 注册锁的维护者可以写 paused。两方先声明自己再检查对方，声明和
 * 检查都使用顺序一致性，避免两边同时读到 0。这里不支持嵌套。 */
typedef struct {
    _Alignas(XB_CACHE_LINE) atomic_uint active;
    atomic_uint paused;
} xb_route_access;

static inline void xb_access_init(xb_route_access *a) {
    atomic_init(&a->active, 0);
    atomic_init(&a->paused, 0);
}

static inline void xb_owner_leave(xb_route_access *a) {
    atomic_store_explicit(&a->active, 0, memory_order_release);
}

static inline int xb_owner_try_enter(xb_route_access *a) {
    atomic_store(&a->active, 1);
    if (!atomic_load(&a->paused)) return 1;
    xb_owner_leave(a);
    return 0;
}

/* 暂停只等待已进入的这一次操作。owner 退出前不能再取注册锁，
 * 也不能跨越 I/O 等待、用户回调或者另一个分片的进入点。 */
static inline void xb_access_pause(xb_route_access *a) {
    atomic_store(&a->paused, 1);
    while (atomic_load(&a->active)) sched_yield();
}

static inline void xb_access_resume(xb_route_access *a) {
    atomic_store(&a->paused, 0);
}

#endif
