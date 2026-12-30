#ifndef XIYA_KERNEL_TRANSACTION_H
#define XIYA_KERNEL_TRANSACTION_H

#include "cache.h"
#include "flow.h"

struct xb_conn;
struct xb_reactor;
enum { XB_CALLER_BUCKETS = 64 };

/* 反向索引由对应分片独占维护，连接间不共享链头。
 * 同步调用方用单链头，异步调用方复用取消索引并用位图跳过空桶。 */
typedef struct {
    _Alignas(XB_CACHE_LINE) unsigned count;
    uint32_t caller_head, target_head;
    uint64_t active_buckets;
} xb_inflight;

/* 分片内槽下标加一，0 为空。两个双向索引沿用原来两枚 64 位取消链接的空间。 */
typedef struct { uint32_t prev, next; } xb_pending_link;

typedef struct xb_pending {
    unsigned bucket, prev, next; /* 时间轮槽号和双向链 */
    unsigned shared_slot; /* 1 起，0 表示未使用共享请求槽 */
    uint64_t shared_route; /* 租用时的边号和代际，用于常数时间归还 */
    xb_pending_link from, to;
    xb_stream_route *stream; /* 仅在分块或双向传输期间分配，由本票独占 */
    int used;
    uint64_t sampled_at_us; /* 零表示本次不采样 */
    uint64_t key;
    struct xb_conn *caller;
    uint64_t caller_id;
    struct xb_conn *target; /* 目标模块: 模块断开时用它失败等待中的请求 */
    /* 回收时刻 (monotonic ms)。**由调用方声明的预算决定**, 不是写死的常量:
     * 调用方指定了 timeout_ms 就以它为准 (+宽限), 没指定才用 XB_PENDING_TTL_MS 兜底。
     * 用固定 TTL 猜"调用方大概放弃了"会猜错 —— 长任务的回复到达时配对已被回收,
     * 回复被丢弃, 调用方等满自己的预算拿到假超时, 而任务其实成功了。 */
    long long expire_at;
} xb_pending;

/* 调用者已进入对应分片或暂停该分片。外部票号必须用 xb_pending_get 校验完整代际。 */
void xb_pending_init(struct xb_reactor *r, unsigned capacity);
void xb_pending_arm(struct xb_reactor *r, xb_pending *p);
xb_pending *xb_pending_put(struct xb_reactor *r, struct xb_conn *caller, uint64_t caller_id,
                           struct xb_conn *target, uint32_t timeout_ms);
xb_pending *xb_pending_get(struct xb_reactor *r, uint64_t key);
/* 只有完整票号匹配且本次成功回收才返回 1。 */
int xb_pending_del(struct xb_reactor *r, uint64_t key);
int xb_pending_expire_batch(struct xb_reactor *r, long long now, unsigned budget);
void xb_pending_expire(struct xb_reactor *r, long long now);

void xb_transactions_disconnect(struct xb_reactor *r, struct xb_conn *c);
/* 返回非空时仍在 *owner 分片内，调用方负责 xb_route_leave。 */
xb_pending *xb_transaction_enter_caller(struct xb_conn *c, uint64_t ticket, struct xb_reactor **owner);
void xb_transaction_cancel(struct xb_conn *c, uint64_t ticket);
/* 所有执行线程均已退出时调用。 */
void xb_transactions_shutdown(xbus_broker *b);

#endif
