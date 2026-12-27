/* xiya/bus/bus_client.h — 客户端侧（发请求的角色）+ 连接句柄操作
 *
 * 客户端: xbus_client_open 连接, xbus_message 构造请求, channel_write/send/call 发送,
 * channel_read/recv 收消息。call = send + 等匹配 req_id 的 reply (业务结果看 reply.error_code)。
 * 句柄操作 (fd/close/register/内省) 客户端与模块共用。
 */
#ifndef XIYA_BUS_CLIENT_H
#define XIYA_BUS_CLIENT_H

#include <xiya/bus/bus_defs.h>
#include <xiya/bus/bus_error.h>
#include <xiya/bus/bus_message.h>

#ifdef __cplusplus
extern "C" {
#endif

/* 客户端连接 (name 只用于日志/回显; 不能含 '.') */
xbus_code xbus_client_open(const char *socket_path, const char *name, xbus_channel **out);

/* 客户端 write/read 是逐帧接口。自动分块和重组使用 xbus_channel_call。
 * 阻塞发送 (写不出去才失败; 不等回复)。
 * 写有**墙钟总上限** (内部 30s), 不再是无限阻塞: 对端"活着但不读"时会在上限处失败。
 * 失败码区分两种情形: UNAVAILABLE = 对端没了/IO 错; PROTOCOL = 写预算耗尽, 此时可能
 * 已写出去半个帧, **流已毒化, 句柄必须 close 或换新, 不能继续用**。 */
xbus_code xbus_channel_write(xbus_channel *ch, xbus_message *m);
/* 收消息: timeout_ms < 0 = 阻塞等; = 0 = 非阻塞轮询; > 0 = 最多等 timeout_ms */
xbus_code xbus_channel_read(xbus_channel *ch, xbus_message *out, int timeout_ms);

/* 阻塞调用: send + 等匹配 req_id 的 reply (业务结果看 reply.error_code)。
 * 本地双方和 Broker 均协商 XBUS_FEAT_STREAM 时，超出单帧的 JSON 请求或回复
 * 自动分块，在接收端重组后交付。每个方向最多 XBUS_ASSEMBLY_MAX 字节。
 * timeout_ms 是**端到端预算, 覆盖发送与等回复两段** —— 此前它只约束等回复, 发送阶段
 * 无限阻塞, 于是对端不读时整个 call 永久挂住、预算形同虚设。
 * timeout_ms > 0: 预算随请求上线, broker 的配对回收时刻以它为准 (+几秒宽限)。
 * timeout_ms < 0: 等回复无限, 携带 XB_TIMEOUT_INFINITE 哨兵, 配对**不设到期时刻**
 *   (调用方断连仍由 conn_cleanup 摘除)。发送阶段仍有内部 30s 上限。
 * timeout_ms == 0: **不是非阻塞调用** (这点与 xbus_channel_read 的 0 不同) ——
 *   发送阶段仍取内部默认上限 (30s), 随后等回复段立刻 TIMEOUT。要非阻塞探测请用
 *   xbus_channel_read(ch, &msg, 0), 不要用 call(..., 0, ...)。
 *   **已知限制**: 协议里 timeout_ms=0 表示"未携带", 无法表达"立即放弃", 所以调用方
 *   虽立刻返回 TIMEOUT, broker 侧配对仍按兜底时限 (默认 5 分钟) 回收。这是有界、
 *   自愈的孤儿条目, 不影响正确性 (迟到的回复会被下一次 call 的"非本次回复"逻辑清掉)。 */
xbus_code xbus_channel_call(xbus_channel *ch, xbus_message *req, int timeout_ms,
                            xbus_message *reply);

/* 显式调用目标模块的 start/stop 能力 verb; 失败返回错误码 */
static inline xbus_code xbus_channel_start(xbus_channel *ch, const char *dst, int timeout_ms) {
    xbus_message req, rep;
    xbus_code rc;
    if (!ch || !dst) return XBUS_ERR_INVALID_ARG;
    xbus_message_init(&req);
    xbus_message_init(&rep);
    rc = xbus_message_request(&req, dst, "start", "{}");
    if (rc == XBUS_OK) {
        rc = xbus_channel_call(ch, &req, timeout_ms, &rep);
        if (rc == XBUS_OK && rep.error_code != 0) rc = (xbus_code)rep.error_code;
    }
    xbus_message_free(&req);
    xbus_message_free(&rep);
    return rc;
}
static inline xbus_code xbus_channel_stop(xbus_channel *ch, const char *dst, int timeout_ms) {
    xbus_message req, rep;
    xbus_code rc;
    if (!ch || !dst) return XBUS_ERR_INVALID_ARG;
    xbus_message_init(&req);
    xbus_message_init(&rep);
    rc = xbus_message_request(&req, dst, "stop", "{}");
    if (rc == XBUS_OK) {
        rc = xbus_channel_call(ch, &req, timeout_ms, &rep);
        if (rc == XBUS_OK && rep.error_code != 0) rc = (xbus_code)rep.error_code;
    }
    xbus_message_free(&req);
    xbus_message_free(&rep);
    return rc;
}
/* 外部事件循环用: 拿 fd 做 poll/epoll, 可读时调 recv(ch, &msg, 0);
 * 调用方不得 close 该 fd, 也不得改它的 O_NONBLOCK —— **该 fd 本来就是非阻塞的**
 * (写侧墙钟 deadline 依赖这一点), 清掉它会让库的写重新变成无限阻塞。
 * 直接在这个 fd 上 recv 的话要自己处理 EAGAIN (暂无数据, 不是断连)。 */
int xbus_channel_fd(const xbus_channel *ch);
/* 与 read/write/call 并发是安全的: close 置 closed 后**等全部在途操作收尾** (life 计数)
 * 再 join worker、关 fd、释放 —— 在途操作要么先完成, 要么拿到 CLOSED。
 * 但 close 返回后指针立即失效, 不得再查询/二次 close (会 UAF); 可能重复关闭请用 close_safe。
 * 在模块自己的 handler 里调用本句柄的 close 是空操作 (会被识别为 worker 自调用并
 * 直接返回, 否则 join 自己就是死锁): 既不关闭也不报错, 要停模块请从别的线程关。 */
void xbus_channel_close(xbus_channel *ch);
/* 安全关闭: close 后把 *ch 置空; 可重复调用 (第二次 *ch==NULL 直接返回)。
 * 普通 close 之后指针立即失效, 不得二次 close (会 UAF)。 */
static inline void xbus_channel_close_safe(xbus_channel **ch) {
    if (ch && *ch) { xbus_channel_close(*ch); *ch = NULL; }
}
/* 模块在握手后重声明 verbs/ops (REGISTER 帧, 不重连); 同步等 REGISTER_ACK。
 * 不能在 handler 里调: ack 由本句柄的 worker 投递, 在 handler 里等它必死锁 -> INVALID_STATE */
xbus_code xbus_channel_register(xbus_channel *ch, uint32_t verbs, const char *const *ops,
                                int op_count, int timeout_ms);
/* 本句柄的模块 ID (broker 分配, 握手 ack 里给); 客户端句柄返回 0 */
uint32_t xbus_channel_module_id(const xbus_channel *ch);
/* 对端 capability 位 (握手 ack 的 feat); 老 broker 不带 = 0, 调用方据此降级 */
uint32_t xbus_channel_peer_features(const xbus_channel *ch);
/* 对端是否已 gone: 模块句柄的 worker 因对端断开而退出 (非本端主动 close) 时置位,
 * 一次性、不清零; 空句柄与客户端句柄的语义见下。
 * 存在的理由: on_disconnect 是一次性回调, 可能在调用方把句柄登记进自己的状态之前就
 * 触发 (事件丢失), 调用方会永久以为还连着。有了可查询状态, 就能在登记之后补一次判定,
 * 不必依赖回调时序。客户端句柄没有 worker, 恒返回 0 —— 客户端侧的断连由
 * read/write/call 的返回码 (CLOSED/PROTOCOL/UNAVAILABLE) 同步体现。 */
int xbus_channel_peer_gone(const xbus_channel *ch);
int xbus_channel_is_closed(const xbus_channel *ch);
const char *xbus_channel_name(const xbus_channel *ch);

#ifdef __cplusplus
} /* extern "C" */
#endif

#endif /* XIYA_BUS_CLIENT_H */
