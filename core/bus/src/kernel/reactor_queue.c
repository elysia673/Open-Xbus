#include "connection.h"
#include "reactor_queue.h"
#include <assert.h>

void xb_ready_add(xb_ready_queue *queue, xb_conn *c, unsigned events) {
    if (!c->events) {
        if (queue->tail) queue->tail->ready_next = c;
        else queue->head = c;
        queue->tail = c;
    }
    c->events |= events;
}

xb_conn *xb_ready_take(xb_ready_queue *queue) {
    xb_conn *c = queue->head;
    if (!c) return NULL;
    queue->head = c->ready_next;
    if (!queue->head) queue->tail = NULL;
    c->ready_next = NULL;
    return c;
}

/* 仅在空链上登记休眠，发布链头与消费休眠标记是同一次 CAS。
 * 生产者只比较旧链头的数值，绝不解引用它，地址复用也不依赖旧节点的 next。 */
enum { XB_INBOX_SLEEPING = 1 };
_Static_assert(_Alignof(xb_conn) > 1, "inbox tag requires aligned connections");

int xb_inbox_post(xb_reactor_inbox *inbox, xb_conn *c, unsigned events) {
    assert(events);
    /* 同一连接只发布一次。与消费者清零的 release 配对，之后才能改写 next。 */
    if (atomic_fetch_or_explicit(&c->inbox_events, events, memory_order_acq_rel)) return 0;
    uintptr_t head = atomic_load_explicit(&inbox->head, memory_order_relaxed);
    do {
        c->inbox_next = head == XB_INBOX_SLEEPING ? 0 : head;
    } while (!atomic_compare_exchange_weak_explicit(&inbox->head, &head, (uintptr_t)c,
                                                     memory_order_release, memory_order_relaxed));
    return head == XB_INBOX_SLEEPING;
}

static void drain(xb_reactor_inbox *inbox, xb_ready_queue *queue, xb_conn *cancel) {
    /* 所有生产者都以 RMW 发布。一次 acquire 摘下整批，再逆序恢复发布顺序。 */
    uintptr_t head = atomic_exchange_explicit(&inbox->head, 0, memory_order_acquire);
    xb_ready_queue batch = {0};
    while (head > XB_INBOX_SLEEPING) {
        xb_conn *c = (xb_conn *)head;
        /* 先保存 next，清零后生产者随时可能重新发布此节点。 */
        head = c->inbox_next;
        unsigned events = atomic_exchange_explicit(&c->inbox_events, 0, memory_order_acq_rel);
        assert(events);
        if (c == cancel) continue;
        if (!c->events) {
            c->ready_next = batch.head;
            batch.head = c;
            if (!batch.tail) batch.tail = c;
        }
        c->events |= events;
    }
    if (!batch.head) return;
    if (queue->tail) queue->tail->ready_next = batch.head;
    else queue->head = batch.head;
    queue->tail = batch.tail;
}

void xb_inbox_collect(xb_reactor_inbox *inbox, xb_ready_queue *queue, int may_sleep) {
    if (may_sleep && !queue->head) {
        uintptr_t head = 0;
        if (atomic_compare_exchange_strong_explicit(&inbox->head, &head, XB_INBOX_SLEEPING,
                                                    memory_order_relaxed, memory_order_relaxed) ||
            head == XB_INBOX_SLEEPING) return;
    } else if (!atomic_load_explicit(&inbox->head, memory_order_relaxed)) {
        return;
    }
    drain(inbox, queue, NULL);
}

void xb_inbox_cancel(xb_reactor_inbox *inbox, xb_ready_queue *queue, xb_conn *c) {
    /* 断连已排除该节点的生产者。无需在共享链表中间摘节点，也不能丢掉其他连接。 */
    if (atomic_load_explicit(&c->inbox_events, memory_order_acquire)) drain(inbox, queue, c);
}
