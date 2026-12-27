#ifndef XIYA_KERNEL_SPSC_H
#define XIYA_KERNEL_SPSC_H

#include "cache.h"
#include <stdatomic.h>

/* 一个生产者，一个逻辑消费者。多个代为排空的线程必须在外部串行化。
 * 索引按 unsigned 自然回绕，载荷数组容量必须为 2 的幂。 */
typedef struct {
    _Alignas(XB_CACHE_LINE) atomic_uint head;
    _Alignas(XB_CACHE_LINE) atomic_uint tail;
} xb_spsc;

static inline void xb_spsc_init(xb_spsc *q) {
    atomic_init(&q->head, 0);
    atomic_init(&q->tail, 0);
}

/* 未发布前生产者独占该位置，满时不改变队列，允许走原有回退路径。 */
static inline int xb_spsc_reserve(xb_spsc *q, unsigned capacity, unsigned *position) {
    unsigned h = atomic_load_explicit(&q->head, memory_order_relaxed);
    if (h - atomic_load_explicit(&q->tail, memory_order_acquire) >= capacity) return 0;
    *position = h;
    return 1;
}

static inline void xb_spsc_publish(xb_spsc *q, unsigned position) {
    atomic_store_explicit(&q->head, position + 1, memory_order_release);
}

/* 本批只借用 [begin, end)，读完最后一个载荷再归还整批。 */
static inline unsigned xb_spsc_batch(xb_spsc *q, unsigned *begin) {
    *begin = atomic_load_explicit(&q->tail, memory_order_relaxed);
    return atomic_load_explicit(&q->head, memory_order_acquire);
}

static inline void xb_spsc_release(xb_spsc *q, unsigned end) {
    atomic_store_explicit(&q->tail, end, memory_order_release);
}

#endif
