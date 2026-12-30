#ifndef XIYA_KERNEL_REACTOR_H
#define XIYA_KERNEL_REACTOR_H

#include "connection.h"
#include "statistics.h"
#include "reactor_queue.h"
#include "timer_wheel.h"
#include "slot_table.h"
#include "spsc.h"
#include "route_access.h"

/* 每对 Reactor 一条单生产者队列。只保存来源 MID，不能把连接指针或
 * 解码缓冲区借到下一轮 I/O。大回复仍由有界帧路径完成。 */
enum { XB_COMPLETIONS = 64, XB_INLINE_REPLY = 4096 };
typedef struct {
    uint64_t ticket;
    uint32_t mid;
    int code;
    size_t len;
    char bytes[XB_INLINE_REPLY + 1];
} xb_completion;
typedef struct {
    xb_spsc cursor;
    _Alignas(XB_CACHE_LINE) xb_completion items[XB_COMPLETIONS];
} xb_completion_ring;
_Static_assert((XB_COMPLETIONS & (XB_COMPLETIONS - 1)) == 0, "ring capacity must divide cursor range");

struct xb_reactor {
    struct xbus_broker *broker;
    pthread_t thread;
    int epfd; /* epoll 或 kqueue 实例，poll 回退路径为 -1 */
    int wake_read, wake_write; /* Linux eventfd，其他平台非阻塞管道。 */
    unsigned index;

    /* 每个来源独占一条缓存行。本线程直入 ready，自身的下标留给外部生产者。 */
    xb_reactor_inbox inbox[XBUS_BROKER_MAX_REACTORS];

    /* 每个分片占用全局 pending 表中的连续区间。跨线程回复按 gid 定位分片。 */
    xb_route_access access;
    xb_pending *pending;
    xb_slot_table slots;
    xb_timer_wheel wheel;
    xb_shard_stats stats;
    xb_completion_ring *results;
    atomic_uint result_sources;
    unsigned previous_owner; /* 上一次跨核响应的目的分片 + 1 */

    /* 以下字段只有本线程读写。 */
    _Alignas(XB_CACHE_LINE) unsigned wake_mask; /* 本轮需要唤醒的其他 Reactor，离开分片后再写 fd。 */
    int live_count;
    xb_ready_queue ready;
    xb_conn *live[XB_CONNS_MAX];
    _Alignas(XB_CACHE_LINE) char decode_scratch[XBUS_MAX_MESSAGE];
};

/* 每次只访问一个分片。退出后不能继续使用借来的目标、op 或 pending。 */
void xb_route_enter(xb_reactor *r);
void xb_route_leave(xb_reactor *r);

/* ---- bus_reactor.c ---- */
enum { XB_IO_READ = 1, XB_IO_WRITE = 2, XB_IO_ABORT = 4 };
void xb_reactors_destroy(xbus_broker *b);
int xb_reactor_listen(xbus_broker *b, int fd);
void xb_reactor_schedule(xb_conn *c, unsigned events);
void xb_reactor_run(xbus_broker *b);
void xb_broker_add_conn(xbus_broker *b, int cfd, xb_transport tr);

#endif
