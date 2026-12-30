#ifndef XIYA_KERNEL_WIRE_INTERNAL_H
#define XIYA_KERNEL_WIRE_INTERNAL_H

#include "message.h"
#include "transport.h"
#include "cJSON.h"

typedef struct xb_reactor xb_reactor;

/* ---- net.c ---- */
long long xb_now_ms(void); /* CLOCK_MONOTONIC 毫秒 (broker/pending/net 共用) */
void xb_set_nosigpipe(int fd);
/* 总线帧 socket 一律非阻塞 —— 写侧墙钟 deadline 的前提。
 * 不能用 SO_SNDTIMEO 代替: macOS 上它对 AF_UNIX 不生效, 而 poll(POLLOUT) 只保证
 * "有一点空间", 阻塞 fd 上 send(整帧) 会一直等到写完, deadline 检查轮不到。 */
int xb_set_nonblock(int fd);
/* 读一整帧; *frame 指向 r->buf (下次读失效), *frame_len 为 total_len */
xbus_code xb_reader_read_frame(xb_reader *r, const uint8_t **frame, size_t *frame_len,
                               int timeout_ms);
/* 成功 *line 指向 r->buf (下次读失效); 空行返回 XBUS_ERR_INVALID_ARG */
xbus_code xb_reader_read(xb_reader *r, char **line, int timeout_ms);
/* 成功返回 XBUS_OK 并写 *out_fd; 失败返回错误码 */
xbus_code xb_connect_unix(const char *path, int *out_fd);
xbus_code xb_connect_unix_until(const char *path, int *out_fd, long long deadline);
xbus_code xb_connect_tcp(const char *host, int port, int *out_fd);

/* ---- rpc.c ---- */
/* 统一解析出口 (便于将来换解析器/加指标)。无锁: vendored cJSON 的 global_error 已改
 * 线程局部 (见 third_party/cJSON/cJSON.c 顶部注释), 并发 parse/print 没有共享可变状态。 */
cJSON *xb_json_parse(const char *text);
/* JSON-RPC 数字 id -> uint64。cJSON 用 double 承载数字, 负数/小数/超出 2^53 都不是
 * 合法 id; 直接 (uint64_t)valuedouble 是 UB (float-cast-overflow), 必须先判范围。
 * 返回 1 并写 *out = 合法 id; 返回 0 = item 不是合法数字 id。 */
int xb_json_id(const cJSON *item, uint64_t *out);
/* op 名/ops 表统一校验: 字符集与 validate_op 一致, 重复 op 拒 (method_id 歧义) */
xbus_code xb_ops_validate(const char *const *ops, int n);
uint32_t xb_verb_bit(const char *name);
xbus_code xb_module_contract_validate(uint32_t verbs, const char *const *ops, int n);
xbus_code xb_module_version_validate(const char *version);
xbus_code xb_contract_validate(const char *json);

/* JSON-RPC 只剩这一条编码路径: broker 在握手前/帧解码失败时回错误行。
 * 完整的 JSON-RPC request/reply codec 已随二进制帧迁移删除 (内部协议不含 JSON)。 */
char *xb_rpc_error_line(uint64_t id, int has_id, int code);

/* ---- bus_frame_msg.c ---- */
/* 仅供 Broker 同步分发。DATA 正文借用原帧，文本借用 decode_scratch，不可释放。 */
xbus_code xb_frame_unpack_borrowed(const xb_indexed_frame *frame, xbus_message *m,
                                   long long *deadline, xb_reactor *r);

xbus_code xb_frame_write(const xb_frame_plan *plan, uint16_t version, uint8_t *out, size_t cap);

/* 仅借用本次解码成功的原帧或 SDK 生成的只读正文，普通编码传 NULL。 */
xbus_code xb_frame_encode_routed(const xbus_message *m, uint16_t version, long long deadline,
                                 uint8_t *out, size_t out_cap, size_t *out_len,
                                 const xb_field_view *validated_body);

/* 保留相对预算以兼容旧端点。绝对时刻不进入公共 ABI，也不跨 MQTT 发送。 */
xbus_code xb_frame_encode_until(const xbus_message *m, uint16_t version, long long deadline,
                                uint8_t *out, size_t out_cap, size_t *out_len);
xbus_code xb_frame_decode_local(const uint8_t *data, size_t len, xbus_message *m,
                                size_t *consumed, long long *deadline);
static inline int xb_refresh_budget(xbus_message *m, long long deadline) {
    if (!deadline) return 1;
    long long left = deadline - xb_now_ms();
    if (left <= 0) return 0;
    if (left < m->timeout_ms) m->timeout_ms = (uint32_t)left;
    return 1;
}

/* xbus_message <-> binary frame (payload TLV) */
xbus_code xb_frame_encode_message(const xbus_message *m, uint8_t *out, size_t out_cap,
                                  size_t *out_len);
/* 显式帧版本版本 (连接层传协商值) */
xbus_code xb_frame_encode_message_version(const xbus_message *m, uint16_t version,
                                          uint8_t *out, size_t out_cap, size_t *out_len);
xbus_code xb_frame_decode_message(const uint8_t *data, size_t data_len, xbus_message *m,
                                  size_t *consumed);

#endif
