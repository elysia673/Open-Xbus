#ifndef XIYA_KERNEL_REACTOR_QUEUE_H
#define XIYA_KERNEL_REACTOR_QUEUE_H

#include "cache.h"
#include "registry.h"
#include <stdatomic.h>

/* 每个连接固定归属一个执行线程。跨线程收件箱只合并事件，不进行 fd 操作。 */
typedef struct {
    _Alignas(XB_CACHE_LINE) atomic_uintptr_t head; /* 0 = 空闲，1 = 已登记休眠，其他 = 待收取链表。 */
} xb_reactor_inbox;

typedef struct {
    struct xb_conn *head, *tail;
} xb_ready_queue;

/* 就绪队列只有归属线程读写。取出后处理期间保留 events，处理结束后再清除。 */
void xb_ready_add(xb_ready_queue *queue, struct xb_conn *c, unsigned events);
struct xb_conn *xb_ready_take(xb_ready_queue *queue);
/* 返回非零表示从空到非空且消费者准备休眠，调用方负责唤醒。 */
int xb_inbox_post(xb_reactor_inbox *inbox, struct xb_conn *c, unsigned events);
void xb_inbox_collect(xb_reactor_inbox *inbox, xb_ready_queue *queue, int may_sleep);
/* 仅 owner 调用。调用前必须已摘除连接并等全部针对它的生产者退出。 */
void xb_inbox_cancel(xb_reactor_inbox *inbox, xb_ready_queue *queue, struct xb_conn *c);

#endif
