/* frame 层私有接口。仅在校验 payload TLV 的过程中借用字段，不改变公共帧 API。 */
#ifndef XIYA_FRAME_INTERNAL_H
#define XIYA_FRAME_INTERNAL_H

#include <xiya/bus/frame.h>

/* 仅限完整编码、尚未写出的普通请求。 */
void xb_frame_resequence(uint8_t *frame, uint32_t sequence);

/* 先判长度矛盾，再判断是否收齐。分帧和完整解码共用同一规则。 */
static inline int xb_frame_check_lengths(uint16_t header, uint32_t total) {
    if (header < XBUS_FRAME_HEADER_SIZE) return XBUS_FRAME_ERR_HEADER;
    if (total < header || total > XBUS_FRAME_MAX_SIZE) return XBUS_FRAME_ERR_TOTAL;
    return XBUS_FRAME_OK;
}

/* 只有整帧解码成功后，调用方才可以使用收集到的字段。 */
typedef void (*xb_field_visitor)(void *ctx, uint16_t type, const uint8_t *data, size_t len);
int xb_frame_decode_visit(const uint8_t *data, size_t data_len, xbus_frame_view *out,
                          size_t *consumed, xb_field_visitor visit, void *ctx);

#endif
