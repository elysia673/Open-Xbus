// core/bus/include/xiya/bus/frame.h — 总线二进制报文帧 (48B Header + 可选 Extension + TLV Payload)
//
// 设计目标:
//   - 替代当前基于文本行的内部帧, 让长度/类型/ID 显式;
//   - 纯 C, 不依赖 cJSON/socket, 可在 core 与接入层之间复用;
//   - 单帧总长 (Header + Extension + Payload) 不超过 65536 字节;
//   - 所有多字节字段在线上使用大端 (network byte order).
//
// 字段布局 (固定 48 字节):
//
//   offset size field         说明
//   0      4    magic         固定 0x58425553 ("XBUS")
//   4      2    version       协议版本, 当前 1
//   6      2    header_len    48 + extension_len
//   8      4    total_len     header_len + payload_len (<= 65536)
//   12     2    message_type  1=REQUEST 2=REPLY 3=NOTIFY 4=REGISTER 5=REGISTER_ACK 6=READY
//   14     2    flags          见 XBUS_FRAME_FLAG_*
//   16     8    request_id    请求关联 ID
//   24     4    source_id     发送模块 ID (0 = broker)
//   28     4    target_id     目标模块 ID (0 = 广播/任意)
//   32     4    interface_id  接口 ID
//   36     4    method_id     方法 ID
//   40     4    sequence      发送方每连接单调递增序号, 2^32 回绕 (仅诊断)
//   44     4    reserved      必须为 0
//
// Extension: 紧跟在 48B Header 后的 TLV 序列, 放协议级元数据:
//   u16 type (大端) + u16 len (大端) + len 字节 value, 无填充.
//   header_len - 48 必须等于所有 TLV 的总长.
//
// Payload: 紧跟 Extension 后的 TLV 序列, 放业务字段:
//   u16 type + u16 len + value, 无填充; 必须精确填满 payload_len.
//
//   Payload 类型段:
//     0x0001..0x00FF  协议标准字段 (见下)
//     0x0100..0x01FF  总线内部保留 (SRC/DST/OP/BODY/ERROR, 由 bus 层定义)
//     0x0200..0xFFFF  业务自定义字段
//
//   Payload 常用字段类型:
//     XBUS_FIELD_RAW    1  不透明字节
//     XBUS_FIELD_STRING 2  UTF-8 字符串 (名字/错误等, 不承载 JSON)
//     XBUS_FIELD_I64    3  8 字节, 大端有符号
//     XBUS_FIELD_U64    4  8 字节, 大端无符号
//     XBUS_FIELD_BOOL   5  1 字节, 0/1
//     XBUS_FIELD_ERROR  6  UTF-8 错误文本
//
//   注意: 内部协议不定义 JSON。JSON/REST 只属于接入层;
//   接入层把 JSON 解成普通字段后, 用 TLV 放进内部帧。
//
// 例: payload = [STRING "clock"] [I64 42]
//   -> 00 02 00 05 "clock" 00 03 00 08 <i64 大端>
#pragma once

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#define XBUS_FRAME_MAGIC 0x58425553u /* "XBUS" */
#define XBUS_FRAME_VERSION 1u
#define XBUS_FRAME_HEADER_SIZE 48u
#define XBUS_FRAME_MAX_SIZE 65536u
#define XBUS_FRAME_TLV_HEADER_SIZE 4u

/* 兼容旧命名 */
#define XBUS_FRAME_EXT_HEADER_SIZE XBUS_FRAME_TLV_HEADER_SIZE

enum {
    XBUS_FRAME_OK = 0,
    XBUS_FRAME_ERR_ARG = -1,
    /* decode 语义=数据不足/帧未收全(截断, "再等等"); 编码侧=超出缓冲/尺寸上限。
     * "超长"(total_len>64K) 在 decode 是 ERR_TOTAL, 不是 SIZE。流式调用方须自己
     * 区分半包与坏帧; bus 读侧凑整帧才解码, 不会把半包送进来。 */
    XBUS_FRAME_ERR_SIZE = -2,
    XBUS_FRAME_ERR_MAGIC = -3,
    XBUS_FRAME_ERR_VERSION = -4,
    XBUS_FRAME_ERR_HEADER = -5,
    XBUS_FRAME_ERR_TOTAL = -6, /* decode: total_len 超 64K 或 < header_len (真坏/超长) */
    XBUS_FRAME_ERR_EXT = -7,
    XBUS_FRAME_ERR_FLAGS = -8,
    XBUS_FRAME_ERR_RESERVED = -9,
    XBUS_FRAME_ERR_TYPE = -10,
    XBUS_FRAME_ERR_PAYLOAD = -11,
};

typedef enum xbus_frame_type {
    XBUS_FRAME_REQUEST = 1,
    XBUS_FRAME_REPLY = 2,
    XBUS_FRAME_NOTIFY = 3,
    XBUS_FRAME_REGISTER = 4,      /* 模块 -> broker: 声明/重声明 name+verbs+ops */
    XBUS_FRAME_REGISTER_ACK = 5,  /* broker -> 模块: 回 mid; 失败带 ERROR flag */
    XBUS_FRAME_READY = 6,         /* 模块 -> broker: 声明就绪 (READY_GATE 连接) */
    XBUS_FRAME_PING = 7,          /* 模块 -> broker: 应用层心跳, 续租 */
    XBUS_FRAME_PONG = 8,          /* broker -> 模块: 心跳应答 */
    XBUS_FRAME_STREAM_OPEN = 9,
    XBUS_FRAME_STREAM_DATA = 10,
    XBUS_FRAME_STREAM_WINDOW = 11,
    XBUS_FRAME_STREAM_END = 12,
    XBUS_FRAME_STREAM_CANCEL = 13,
    XBUS_FRAME_STREAM_ERROR = 14,
} xbus_frame_type;

enum {
    XBUS_FRAME_FLAG_ERROR = 1u << 0, /* 错误回复: payload 通常带 XBUS_FIELD_ERROR */
};

/* Payload 标准字段类型 */
enum xbus_field_type {
    XBUS_FIELD_RAW = 1,
    XBUS_FIELD_STRING = 2,
    XBUS_FIELD_I64 = 3,
    XBUS_FIELD_U64 = 4,
    XBUS_FIELD_BOOL = 5,
    XBUS_FIELD_ERROR = 6,
};

/* 主机字节序的结构体; encode/decode 负责与线上大端互转 */
typedef struct xbus_frame_header {
    uint32_t magic;
    uint16_t version;
    uint16_t header_len;
    uint32_t total_len;
    uint16_t message_type;
    uint16_t flags;
    uint64_t request_id;
    uint32_t source_id;
    uint32_t target_id;
    uint32_t interface_id;
    uint32_t method_id;
    uint32_t sequence;
    uint32_t reserved;
} xbus_frame_header;

/* 解码视图: 指向调用方缓冲区, 不拷贝, 生命周期同输入数据 */
typedef struct xbus_frame_view {
    xbus_frame_header header;
    const uint8_t *ext; /* 指向 48B 之后, ext_len 字节 */
    size_t ext_len;
    const uint8_t *payload; /* 指向 ext 之后, payload_len 字节 */
    size_t payload_len;
} xbus_frame_view;

/* 48 */
size_t xbus_frame_header_size(void);

/*
 * 编码一帧。
 * magic/version/header_len/total_len 由本函数填写, 调用方可留 0;
 * message_type/flags/request_id/ids/sequence/reserved 由调用方填写。
 * ext/ext_len: 协议扩展 TLV, 可为 NULL/0; 必须是完整合法 TLV.
 * payload/payload_len: 业务字段 TLV, 可为 NULL/0; 必须是完整合法 TLV.
 * out_cap 必须 >= 48 + ext_len + payload_len, 且总长 <= 65536.
 * 成功返回 XBUS_FRAME_OK, *out_len = total_len.
 */
int xbus_frame_encode(const xbus_frame_header *header, const void *ext, size_t ext_len,
                      const void *payload, size_t payload_len, uint8_t *out, size_t out_cap,
                      size_t *out_len);

/* 带显式帧版本的编码: version 必须为 [1, XBUS_FRAME_VERSION]。
 * 多版本并用时由连接层把协商值传进来, 不再由调用方事后改帧头字节。 */
int xbus_frame_encode_version(const xbus_frame_header *header, uint16_t version,
                              const void *ext, size_t ext_len, const void *payload,
                              size_t payload_len, uint8_t *out, size_t out_cap,
                              size_t *out_len);

/*
 * 只写 48B 头, 校验规则与 xbus_frame_encode 一致。
 * 供"先算 payload 长度、再把 TLV 直接写进头后面"的零 scratch 编码路径:
 * 写完头后调用方往 out + XBUS_FRAME_HEADER_SIZE 追加 TLV, 总长自己保证 <= out_cap.
 */
int xbus_frame_write_header(const xbus_frame_header *header, size_t ext_len, size_t payload_len,
                            uint8_t *out, size_t out_cap);

/* 同 xbus_frame_write_header, 但显式指定帧版本 */
int xbus_frame_write_header_version(const xbus_frame_header *header, uint16_t version,
                                    size_t ext_len, size_t payload_len, uint8_t *out,
                                    size_t out_cap);

/*
 * 解码一帧。
 * data_len 可以大于一帧 (流式); *consumed (可空) 返回本帧消耗字节数.
 * 校验 magic/version/header_len/total_len/flags/reserved/extension/payload TLV.
 */
int xbus_frame_decode(const uint8_t *data, size_t data_len, xbus_frame_view *out,
                      size_t *consumed);

/* 在 extension TLV 中查找 type; 返回 value 指针, *len 为 value 长度; 未找到 NULL */
const uint8_t *xbus_frame_find_ext(const xbus_frame_view *view, uint16_t type, size_t *len);

/* 在 payload TLV 中查找字段; 返回 value 指针, *len 为 value 长度; 未找到 NULL */
const uint8_t *xbus_frame_payload_find(const xbus_frame_view *view, uint16_t type, size_t *len);

/* 遍历重复出现的同类型 payload TLV (REGISTER 的 OPS 列表用)。
 * *cursor 初值 0; 返回下一个匹配值并推进 *cursor; 无更多返回 NULL。 */
const uint8_t *xbus_frame_payload_iter(const xbus_frame_view *view, uint16_t type,
                                       size_t *cursor, size_t *len);

/*
 * 向调用方缓冲区追加一个 TLV (extension 与 payload 通用).
 * buf[buf_cap] 中已有 *used 字节, 成功写 at *used 处并更新 *used.
 */
int xbus_frame_tlv_append(uint8_t *buf, size_t buf_cap, size_t *used, uint16_t type,
                          const void *value, size_t value_len);

/* 兼容旧命名 */
#define xbus_frame_ext_append xbus_frame_tlv_append
#define xbus_frame_payload_append xbus_frame_tlv_append

const char *xbus_frame_strerror(int code);

#ifdef __cplusplus
} /* extern "C" */
#endif
