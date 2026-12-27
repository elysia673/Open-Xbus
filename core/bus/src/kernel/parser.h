#ifndef XIYA_KERNEL_PARSER_H
#define XIYA_KERNEL_PARSER_H

#include <xiya/bus/bus.h>
#include <xiya/bus/frame.h>

/* 只查看字节，不移动游标。完整时 size 包含行尾换行或整帧头，缺字节时返回 MORE。 */
typedef enum { XB_PARSE_MORE, XB_PARSE_READY, XB_PARSE_INVALID, XB_PARSE_OVERSIZE } xb_parse_result;
xb_parse_result xb_parse_line(const char *data, size_t available, size_t *size);
xb_parse_result xb_parse_frame(const uint8_t *data, size_t available, size_t *size);

int xb_body_is_json(const char *body);

/* 借用当前读缓冲区，下一次读之前有效，不能随出站队列保存。 */
typedef struct xb_field_view {
    const uint8_t *data;
    size_t len;
} xb_field_view;

/* 内部 TLV payload 字段 (0x0100..0x01FF 为总线内部保留) */
enum {
    XB_FIELD_SRC = 0x0100,
    XB_FIELD_DST = 0x0101,
    XB_FIELD_OP = 0x0102,
    XB_FIELD_BODY = 0x0103,
    XB_FIELD_ERROR = 0x0104,
    XB_FIELD_VERBS = 0x0105, /* REGISTER: 能力位 (U64) */
    XB_FIELD_OPS = 0x0106,   /* REGISTER: op 名 (STRING, 可重复, 顺序即 method_id) */
    XB_FIELD_MID = 0x0107,   /* REGISTER_ACK: 模块 ID (U64) */
    XB_FIELD_TIMEOUT_MS = 0x0108, /* 剩余预算 (U64, 毫秒) */
    XB_FIELD_OPERATION_ID = 0x0109, /* 可选业务去重 ID (UTF-8 字符串) */
    XB_FIELD_OPERATION_SOURCE = 0x010A, /* 可选调用方来源 (UTF-8 字符串) */
    XB_FIELD_DEADLINE_MS = 0x010B, /* 仅本机 Unix 总线，CLOCK_MONOTONIC 毫秒 */
};

/* 帧结构和消息语义分开检查，保留 Broker 对两类错误的不同处理。 */
typedef struct xb_indexed_frame {
    xbus_frame_view view;
    xb_field_view fields[XB_FIELD_DEADLINE_MS - XB_FIELD_SRC + 1];
    int duplicate;
} xb_indexed_frame;

int xb_frame_index(const uint8_t *data, size_t len, xb_indexed_frame *frame);

#endif
