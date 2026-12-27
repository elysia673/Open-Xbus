/* xiya/bus/bus_message.h — 消息（客户端侧的请求/通知/回复载体）
 *
 * xbus_message 是客户端收发的消息结构; xbus_kind 区分 请求/回复/通知/注册。
 * 字符串字段由 xbus_message_free 释放。模块侧不用它 (模块用 bus_module.h 的 xbus_request)。
 */
#ifndef XIYA_BUS_MESSAGE_H
#define XIYA_BUS_MESSAGE_H

#include <xiya/bus/bus_error.h>

#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/* ---------- 消息种类 ---------- */
typedef enum xbus_kind {
    XBUS_REQUEST = 0,
    XBUS_REPLY = 1,
    XBUS_NOTIFY = 2,
    XBUS_REGISTER = 3,     /* 模块 -> broker: 声明/重声明能力 (通常由 xbus_channel_register 发) */
    XBUS_REGISTER_ACK = 4, /* broker -> 模块: 回模块 ID; 失败带 error_code */
    XBUS_PING = 5,         /* 模块 -> broker: 应用层心跳, 续租 (需协商 XBUS_FEAT_HEARTBEAT) */
    XBUS_PONG = 6,         /* broker -> 模块: 心跳应答, 供模块发现反向连接失效 */
    XBUS_STREAM_OPEN = 7,
    XBUS_STREAM_DATA = 8,
    XBUS_STREAM_WINDOW = 9,
    XBUS_STREAM_END = 10,
    XBUS_STREAM_CANCEL = 11,
    XBUS_STREAM_ERROR = 12,
} xbus_kind;
/* 种类名称 */
const char *xbus_kind_name(int kind);

/* 客户端消息 (请求/通知/收到的回复); 字符串字段由 xbus_message_free 释放。 */
typedef struct xbus_message {
    int kind;
    uint64_t req_id; /* 只读: 由库分配/填充, 调用方不要设置 */
    char *src;
    char *dst;
    char *op;
    char *body;
    int error_code;
    /* 数值化寻址 (可选): 0 = 未指定, 回退字符串路由/op 名。
     * src_id/dst_id = 模块 ID (broker 在握手/REGISTER 时分配, 0 = 客户端或 broker);
     * method_id = 目标模块 op 表里的编号 (下标+1, 0 = 用 op 字符串) */
    uint32_t src_id;
    uint32_t dst_id;
    uint32_t method_id;
    uint32_t sequence; /* 发送方每连接单调递增, 2^32 回绕 (与帧头 u32 对齐); 接收方只记录不强制 (可靠流, 仅诊断) */
    uint32_t timeout_ms;  /* 剩余预算 (毫秒); 0 = 未指定 */
    /* 可选业务去重元数据。operation_source 为空时目标模块使用 broker 背书的 src。 */
    char *operation_id;
    char *operation_source;
    /* 流帧专用。DATA 的 body 是原始字节，必须使用 chunk_len 而非 strlen。 */
    uint32_t stream_value; /* OPEN 总长（0 表示实时流）、DATA/END 序号、WINDOW 新增额度 */
    uint32_t chunk_len;
} xbus_message;

void xbus_message_init(xbus_message *m);
void xbus_message_free(xbus_message *m);

/* 构造请求 */
xbus_code xbus_message_request(xbus_message *m, const char *dst, const char *op,
                               const char *body_json);
/* 构造通知 */
xbus_code xbus_message_notify(xbus_message *m, const char *dst, const char *op,
                              const char *body_json);
/* 复用消息, 设置 body_json */
xbus_code xbus_message_set_body(xbus_message *m, const char *body_json);
/* 设置可选业务去重 ID。source 为 NULL 时由目标模块使用 src；ID 必须非空且不超过 128 字节。 */
xbus_code xbus_message_set_operation(xbus_message *m, const char *operation_id,
                                     const char *source);

#ifdef __cplusplus
} /* extern "C" */
#endif

#endif /* XIYA_BUS_MESSAGE_H */
