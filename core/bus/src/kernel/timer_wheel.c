#include "transaction.h"
#include "timer_wheel.h"

void xb_wheel_remove(xb_timer_wheel *wheel, xb_pending *base, xb_pending *p) {
    if (!p->bucket) return;
    if (wheel->cursor == (unsigned)(p - base) + 1) wheel->cursor = p->next;
    if (p->prev) base[p->prev - 1].next = p->next;
    else wheel->heads[p->bucket - 1] = p->next;
    if (p->next) base[p->next - 1].prev = p->prev;
    p->bucket = p->next = p->prev = 0;
}

void xb_wheel_arm(xb_timer_wheel *wheel, xb_pending *base, xb_pending *p) {
    xb_wheel_remove(wheel, base, p);
    if (p->expire_at == INT64_MAX) return;
    /* 向上取整，避免接近 INT64_MAX 的有限截止时间发生加法溢出。 */
    long long tick = p->expire_at / XB_WHEEL_TICK_MS + (p->expire_at % XB_WHEEL_TICK_MS > 0);
    if (tick <= wheel->tick) tick = wheel->tick + 1;
    unsigned bucket = tick % XB_WHEEL_BUCKETS;
    p->bucket = bucket + 1;
    p->next = wheel->heads[bucket];
    if (p->next) base[p->next - 1].prev = (unsigned)(p - base) + 1;
    wheel->heads[bucket] = (unsigned)(p - base) + 1;
}
