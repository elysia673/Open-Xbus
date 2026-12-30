#ifndef XIYA_KERNEL_LIMITS_H
#define XIYA_KERNEL_LIMITS_H

#include <xiya/bus/bus.h>
#include <stdint.h>

/* 防呆上限: 连接/模块/声明 op/pending (固定数组, 可读性优先) */
#define XB_OPS_MAX 32 /* 单模块可声明的 op 数上限 (method_id = 下标+1) */
/* 全局 pending 表容量，按 Reactor 数分片。
 * 允许编译期覆盖 (-DXB_PENDING_CAP=1024u), 自检里用小表把退化场景跑出来。 */
#ifndef XB_PENDING_CAP
#define XB_PENDING_CAP XBUS_MODULE_PENDING_LIMIT
#endif
/* 调用方**没声明** timeout_ms 时的兜底回收时限。声明了就以声明值为准 (见 xb_pending.expire_at):
 * timeout_ms 是调用方给的准确预算, 不该被内部另一道写死的机制悄悄作废。 */
#define XB_PENDING_TTL_MS (5 * 60 * 1000)
/* 宽限: 回复在调用方截止前一刻到达、但 broker 处理稍晚时, 别把配对提前回收掉。 */
#define XB_PENDING_GRACE_MS 5000
#define XB_OPEN_TIMEOUT_MS 5000            /* 连上后 5s 没 bus.open 就断开 */
/* F-07 目标模块侧业务去重: 只保留已完成结果 TTL; 进行中项永不因 TTL 过期。 */
#ifndef XB_OPERATION_DEDUP_CAPACITY
#define XB_OPERATION_DEDUP_CAPACITY 1024u
#endif
#ifndef XB_OPERATION_DEDUP_TTL_MS
#define XB_OPERATION_DEDUP_TTL_MS (10 * 60 * 1000)
#endif
#ifndef XB_OPERATION_DEDUP_MAX_BYTES
#define XB_OPERATION_DEDUP_MAX_BYTES (4u * 1024u * 1024u)
#endif
#ifndef XB_OPERATION_DEDUP_GLOBAL_BYTES
#define XB_OPERATION_DEDUP_GLOBAL_BYTES (32u * 1024u * 1024u)
#endif

#define XB_OPERATION_BUCKETS 256u

/* F-01 第二阶段: 应用层心跳与租约默认值 (仅协商 XBUS_FEAT_HEARTBEAT 的模块连接启用)。
 * 租约必须显著大于心跳间隔加调度抖动, 否则健康的慢模块会被误删。可编译期覆盖做秒级回归。 */
#ifndef XB_HEARTBEAT_INTERVAL_MS
#define XB_HEARTBEAT_INTERVAL_MS 5000
#endif
#ifndef XB_LEASE_TIMEOUT_MS
#define XB_LEASE_TIMEOUT_MS 15000
#endif

/* 每连接出站队列上限: Broker 只入队, 由事件循环非阻塞写 socket。
 * 目标模块不读时最多囤这么多, 超了丢 notify / 让 request 回 UNAVAILABLE, 不会阻塞路由。 */
#define XB_OUT_MAX_MSGS 256
#define XB_OUT_MAX_BYTES (1024u * 1024u)
/* 同一模块可同时接收 32 个窗口。DATA 独立计量，预留平均 1 KiB
 * 一帧的头部和节点数；不预分配，实际编码长度仍扣全局数据预算。 */
#define XB_MODULE_MAX_STREAMS XBUS_MODULE_STREAM_LIMIT
#define XB_STREAM_OUT_MAX_MSGS (XB_MODULE_MAX_STREAMS * (XBUS_STREAM_WINDOW_BYTES / 1024u))
#define XB_STREAM_OUT_MAX_BYTES (XB_MODULE_MAX_STREAMS * XBUS_STREAM_WINDOW_BYTES + \
    XB_STREAM_OUT_MAX_MSGS * (XBUS_FRAME_HEADER_SIZE + XBUS_FRAME_EXT_HEADER_SIZE))
/* 显式流每消费至少一个 CHUNK 才返还一次额度。双向流的 WINDOW 也可能同时积压。 */
#define XB_OUT_MAX_WINDOWS (XB_MODULE_MAX_STREAMS * (XBUS_STREAM_WINDOW_BYTES / XBUS_STREAM_CHUNK))
/* 每连接的出站对象池: 按需分配, 有界复用, 超额立即释放, 空闲由 serve 周期回收。 */
#ifndef XB_OUT_POOL_MAX_ITEMS
#define XB_OUT_POOL_MAX_ITEMS 4u
#endif
#ifndef XB_OUT_POOL_MAX_BYTES
#define XB_OUT_POOL_MAX_BYTES (64u * 1024u)
#endif
#ifndef XB_OUT_POOL_MAX_ITEM_BYTES
#define XB_OUT_POOL_MAX_ITEM_BYTES (16u * 1024u)
#endif
#ifndef XB_OUT_POOL_IDLE_MS
#define XB_OUT_POOL_IDLE_MS 30000u
#endif
/* Broker 全局数据帧出站预算: 防止大量慢连接各自囤满队列。计入排队与正在发送的
 * 数据帧; send 完成或失败时才释放。控制帧 (错误/握手/REGISTER_ACK) 不走该预算, 仍受
 * 每连接队列上限约束。可用编译期覆盖做小容量回归。 */
#ifndef XB_OUT_GLOBAL_MAX_BYTES
#define XB_OUT_GLOBAL_MAX_BYTES XBUS_MODULE_QUEUE_LIMIT
#endif

_Static_assert(XB_OUT_GLOBAL_MAX_BYTES < SIZE_MAX, "reserved credit sentinel");

#endif
