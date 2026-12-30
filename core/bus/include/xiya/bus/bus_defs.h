/* xiya/bus/bus_defs.h — 核心常量、能力位、ABI 版本与句柄前置声明
 *
 * 框架的"通用词汇": 帧上限、模块 ctx 槽数、协议版本、固定能力 verb 位、握手 capability 位、
 * ABI 版本, 以及两个不透明句柄 (xbus_broker / xbus_channel) 的前置声明。本头自包含。
 */
#ifndef XIYA_BUS_DEFS_H
#define XIYA_BUS_DEFS_H

#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#define XBUS_MAX_MESSAGE (64u * 1024u)
#define XBUS_MODULE_SLOTS 8 /* xbus_request.ctx 插槽数 (类似 nginx r->ctx[]) */
#define XBUS_CONTRACT_MAX 4096u /* xbus_module.contract_json 最大字节数 */
#define XBUS_MODULE_VERSION_MAX 63u /* 可选模块版本字符串最大字节数，缺省为 NULL */
#define XBUS_MQTT_IDENTITY_MAX 64u /* mTLS 代理认证身份最大字节数 */
#define XBUS_OPERATION_ID_MAX 128u /* 可选业务去重 ID / 调用方来源最大字节数 */
#define XBUS_PROTOCOL_VERSION 1u /* 握手帧里的协议版本 */

/* 固定能力 verb 位 (主 op 值域封闭到 13 个 verb): 模块注册时必须声明自己支持的子集,
 * op 可携带非空子名 (如 read.system), 按点号前的主 verb 校验能力位。
 * 0 = 无业务能力。Broker 内建的 state 查询不占用业务位。 */
#define XBUS_VERB_OPEN   (1u << 0)
#define XBUS_VERB_CLOSE  (1u << 1)
#define XBUS_VERB_READ   (1u << 2)
#define XBUS_VERB_WRITE  (1u << 3)
#define XBUS_VERB_DELETE (1u << 4)
#define XBUS_VERB_SEARCH (1u << 5)
#define XBUS_VERB_START  (1u << 6)
#define XBUS_VERB_STOP   (1u << 7)
#define XBUS_VERB_UPDATE (1u << 8)
#define XBUS_VERB_LIST   (1u << 9)
#define XBUS_VERB_EXECUTE (1u << 10)
#define XBUS_VERB_SUBSCRIBE (1u << 11)
#define XBUS_VERB_UNSUBSCRIBE (1u << 12)
#define XBUS_VERB_ALL    (0x1FFFu) /* bit0..12; 漏位会让"全 verb"模块拒对应 verb */
#define XBUS_VERB_ALL_BITS 13u

/* 握手 ack 的 capability 位 (feat 字段); 老对端不带该字段 = 0 */
#define XBUS_FEAT_MID_REGISTER 0x1u /* mid 分配 / REGISTER / 内省模块 "bus" */
#define XBUS_FEAT_ROUTE_PREFIX 0x2u /* 保留位: 前缀路由未实现, 当前不宣告 */
#define XBUS_FEAT_TCP_AUTH 0x4u /* 已退役: TCP 删除, 保留位号 */
#define XBUS_FEAT_READY_GATE 0x8u /* 模块可声明 ready:false 起步, READY 帧置位后才可路由 */
#define XBUS_FEAT_CRYPTO 0x10u    /* 二期占位: 当前必须 0, 接收方忽略; 不进 MASK */
#define XBUS_FEAT_CLOSED_VERBS 0x20u /* 封闭 13 verb / verbs==0 拒绝业务请求 / ops 必须属于 verbs */
#define XBUS_FEAT_MQTT_IDENTITY 0x40u /* bus.list/read 披露 mTLS 代理的认证身份 */
#define XBUS_FEAT_HEARTBEAT 0x80u /* 应用层 PING/PONG 与租约; 未协商的连接保持原行为 */
#define XBUS_FEAT_STREAM 0x100u /* 本地大消息和双向字节流 */
#define XBUS_FEAT_MODULE_STATE 0x200u /* Broker 支持按模块名或 mid 查询 state */
#define XBUS_FEAT_MASK (XBUS_FEAT_MID_REGISTER | \
                        XBUS_FEAT_READY_GATE | XBUS_FEAT_CLOSED_VERBS | \
                        XBUS_FEAT_MQTT_IDENTITY | XBUS_FEAT_HEARTBEAT | XBUS_FEAT_STREAM | \
                        XBUS_FEAT_MODULE_STATE)

/* timeout_ms 的线上哨兵: 调用方声明"无限等"(xbus_channel_call 的 timeout_ms < 0) 时携带。
 * 语义是"调用方不设总线级上限":
 *   - broker 见到它就不给配对设到期时刻 (调用方断连仍由 conn_cleanup 摘除, 不会泄漏);
 *   - 模块见到它应跳过总线级夹紧, 只应用自己的策略上限并照常披露。
 * 0 仍表示"未携带"。**不要把它 static_cast<int>** —— 那会变成 -1。 */
#define XB_TIMEOUT_INFINITE UINT32_MAX

/* ABI 版本: 结构体布局/语义变化时递增; 跨编译单元或 .so 混用前用 xbus_abi_version() 比对。
 * 协议版本 (握手/帧头) 是 XBUS_PROTOCOL_VERSION, 与 ABI 版本是两回事。
 * 4 -> 5: xbus_request 末尾增加 deferred 字段 + xbus_request_defer() (延迟回包)。
 *         新字段追加在末尾, 既有字段偏移不变。
 * 5 -> 6: (a) xbus_broker_stats 末尾增加 notify_drops (投递不出去的 notify 计数),
 *             新字段追加在末尾, 既有字段偏移不变;
 *         (b) **语义变更**: 总线帧 socket 一律非阻塞, xbus_channel_fd() 返回的 fd 带
 *             O_NONBLOCK (写侧墙钟 deadline 的前提)。直接在该 fd 上 recv 的外部使用者
 *             必须自己处理 EAGAIN, 且不得清掉 O_NONBLOCK。外部模块靠比对本版本号发现
 *             这条变更 —— 结构体布局没变, 但行为变了, 所以同样要升。
 * 6 -> 7: **语义变更**: xbus_code_kind 由四类合并为三类 (true/false/abort) ——
 *             XBUS_KIND_SYSTEM 与 XBUS_KIND_FATAL 合并为 XBUS_KIND_ABORT(=2),
 *             不再区分可恢复性; XBUS_KIND_FATAL(=3) 移除。按旧枚举名/值判断分类的
 *             外部模块需改用 XBUS_KIND_ABORT。
 * 7 -> 8: **语义/ABI 变更**: 固定 13 verb 封闭生效 (verbs==0 拒绝全部请求, ops 必须
 *             属于已声明 verbs); xbus_module 末尾追加 contract_json。混用前必须重编译。
 * 8 -> 9: **语义变更**: xbus_broker_stats.drops 除"无目标"外, 还统计 REQUEST/REPLY
 *             及控制错误帧的出站投递失败; NOTIFY 投递失败仍单列 notify_drops。
 *             依赖旧 drops 语义的外部监控/模块必须重新编译并调整判断。
 * 9 -> 10: **ABI 变更**: xbus_module 末尾追加 auth_identity, 用于披露 mTLS 代理的认证身份；
 *             bus.list/read 新增可选 auth_identity 字段。线上握手协议仍为版本 1。
 * 10 -> 11: **协议/ABI 变更**: 新增 XBUS_PING/XBUS_PONG 帧与 XBUS_FEAT_HEARTBEAT 能力位,
 *             协商成功的**模块**连接启用应用层租约 (last_seen_ms/lease_timeout_ms);
 *             xb_conn 末尾追加租约与在途计数字段。未协商心跳的旧模块保持原行为, 不被误删;
 *             有在途请求 (inflight>0) 的模块也不回收 —— 租约是空闲检测器, 慢不等于死。
 * 11 -> 12: **ABI 变更**: xbus_message 末尾追加 operation_id/operation_source,
 *             xbus_request 末尾追加同名字段, 支持目标模块侧的有界业务去重。 */
/* 12 -> 13: xbus_message 增加流元数据，xbus_module 增加流处理函数。
 * xbus_broker_stats 包含额度调拨计数。升级时请重编全部调用方。
 * 13 -> 14: xbus_module 末尾追加可选 version；Broker 内建 state 查询。
 * 14 -> 15: xbus_module_policy 追加调用方配额、公平调度与队列水位。 */
#define XBUS_ABI_VERSION 15u
unsigned xbus_abi_version(void);

/* ---------- 句柄前置声明 (不透明, 定义在库内部) ---------- */
typedef struct xbus_stream xbus_stream;
typedef struct xbus_broker xbus_broker;   /* 服务端 (总线进程) */
typedef struct xbus_channel xbus_channel; /* 连接句柄 (客户端与模块共用, 以 is_module 区分) */

#ifdef __cplusplus
} /* extern "C" */
#endif

#endif /* XIYA_BUS_DEFS_H */
