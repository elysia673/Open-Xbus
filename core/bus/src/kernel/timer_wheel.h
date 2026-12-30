#ifndef XIYA_KERNEL_TIMER_WHEEL_H
#define XIYA_KERNEL_TIMER_WHEEL_H

#include <stdint.h>

enum { XB_WHEEL_BUCKETS = 256, XB_WHEEL_TICK_MS = 100 };
typedef struct {
    long long tick;
    unsigned cursor; /* 分批扫描的下一个槽号加一，移除或重新挂载时同步推进 */
    unsigned heads[XB_WHEEL_BUCKETS]; /* 槽号加一，0 表示空链 */
} xb_timer_wheel;

struct xb_pending;
void xb_wheel_remove(xb_timer_wheel *wheel, struct xb_pending *base, struct xb_pending *p);
void xb_wheel_arm(xb_timer_wheel *wheel, struct xb_pending *base, struct xb_pending *p);

/* 扫描最多一整圈。调用方逐项核对绝对截止时间，未到期的长任务仍留在原桶。 */
static inline int xb_wheel_next(xb_timer_wheel *wheel, long long now, unsigned *head) {
    long long limit = now / XB_WHEEL_TICK_MS;
    if (wheel->tick >= limit) return 0;
    if (limit - wheel->tick > XB_WHEEL_BUCKETS) wheel->tick = limit - XB_WHEEL_BUCKETS;
    *head = wheel->heads[++wheel->tick % XB_WHEEL_BUCKETS];
    return 1;
}

#endif
