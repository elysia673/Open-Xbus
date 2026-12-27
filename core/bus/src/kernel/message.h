#ifndef XIYA_KERNEL_MESSAGE_H
#define XIYA_KERNEL_MESSAGE_H

#include "parser.h"

#define XB_NAME_MAX 64
/* 保留完整名称，过长输入在投递前拒绝，写入端自身也不得越界。 */
static inline int xb_name_fits(const char *name) {
    if (!name || !*name) return 0;
    for (size_t i = 1; i <= XB_NAME_MAX; ++i) if (!name[i]) return 1;
    return 0;
}
static inline void xb_copy_name(char dst[XB_NAME_MAX + 1], const char *src) {
    size_t i = 0;
    if (src) for (; i < XB_NAME_MAX && src[i]; ++i) dst[i] = src[i];
    dst[i] = 0;
}

void xb_message_reset(xbus_message *m);
int xb_operation_text_ok(const char *text);
int xb_op_name_ok(const char *name);
int xb_module_name_ok(const char *name);

/* 先校验并计算精确长度，再在预留的队列项上编码。两步间消息及字段不可修改。 */
typedef struct {
    xbus_frame_header header;
    const xbus_message *msg;
    long long deadline;
    size_t len, src_len, dst_len, op_len, body_len, id_len, source_len;
} xb_frame_plan;

xbus_code xb_frame_prepare(const xbus_message *m, long long deadline,
                           const xb_field_view *validated_body, xb_frame_plan *plan);

xbus_code xb_frame_unpack(const xb_indexed_frame *frame, xbus_message *m, long long *deadline);

/* 内部同步接收可用 chunk 借用 DATA 正文，m->body 留空，其余字段仍由 m 持有。
 * chunk 仅在当前帧有效期内可读，长度为 m->chunk_len。传 NULL 按普通消息解码。 */
xbus_code xb_frame_unpack_stream(const xb_indexed_frame *frame, xbus_message *m,
                                 long long *deadline, const uint8_t **chunk);

/* 同步处理用的临时视图。文本放入 scratch，DATA 借用原帧，均不可 free。 */
xbus_code xb_message_borrow(const xb_indexed_frame *frame, xbus_message *m,
                            long long *deadline, char *scratch, size_t capacity);

#endif
