/* 帧写入与消息编解码的兼容入口。 */
#include "bus_internal.h"
#include <string.h>

static void put_i64(uint8_t *p, int64_t v) {
    uint64_t u = (uint64_t)v;
    p[0] = (uint8_t)(u >> 56);
    p[1] = (uint8_t)(u >> 48);
    p[2] = (uint8_t)(u >> 40);
    p[3] = (uint8_t)(u >> 32);
    p[4] = (uint8_t)(u >> 24);
    p[5] = (uint8_t)(u >> 16);
    p[6] = (uint8_t)(u >> 8);
    p[7] = (uint8_t)u;
}

xbus_code xb_frame_encode_message_version(const xbus_message *m, uint16_t version,
                                          uint8_t *out, size_t out_cap, size_t *out_len) {
    return xb_frame_encode_until(m, version, 0, out, out_cap, out_len);
}

xbus_code xb_frame_encode_until(const xbus_message *m, uint16_t version, long long deadline,
                                uint8_t *out, size_t out_cap, size_t *out_len) {
    return xb_frame_encode_routed(m, version, deadline, out, out_cap, out_len, NULL);
}

xbus_code xb_frame_encode_routed(const xbus_message *m, uint16_t version, long long deadline,
                                 uint8_t *out, size_t out_cap, size_t *out_len,
                                 const xb_field_view *validated_body) {
    xb_frame_plan plan;
    if (!m || !out || !out_len) return XBUS_ERR_INVALID_ARG;
    xbus_code rc = xb_frame_prepare(m, deadline, validated_body, &plan);
    if (rc == XBUS_OK) rc = xb_frame_write(&plan, version, out, out_cap);
    if (rc == XBUS_OK) *out_len = plan.len;
    return rc;
}

xbus_code xb_frame_write(const xb_frame_plan *plan, uint16_t version, uint8_t *out, size_t cap) {
    const xbus_message *m = plan->msg;
    const size_t payload_len = plan->len - XBUS_FRAME_HEADER_SIZE;
    const long long deadline = plan->deadline;
    size_t used = 0;
    uint8_t *tlv;
    int rc;
    rc = xbus_frame_write_header_version(&plan->header, version, 0, payload_len, out, cap);
    if (rc == XBUS_FRAME_ERR_SIZE) return XBUS_ERR_TOO_LARGE;
    if (rc != XBUS_FRAME_OK) return XBUS_ERR_PROTOCOL;

    tlv = out + XBUS_FRAME_HEADER_SIZE;
    if (plan->src_len) {
        rc = xbus_frame_tlv_append(tlv, payload_len, &used, XB_FIELD_SRC, m->src, plan->src_len);
        if (rc != XBUS_FRAME_OK) return XBUS_ERR_TOO_LARGE;
    }
    if (plan->dst_len) {
        rc = xbus_frame_tlv_append(tlv, payload_len, &used, XB_FIELD_DST, m->dst, plan->dst_len);
        if (rc != XBUS_FRAME_OK) return XBUS_ERR_TOO_LARGE;
    }
    if (plan->op_len) {
        rc = xbus_frame_tlv_append(tlv, payload_len, &used, XB_FIELD_OP, m->op, plan->op_len);
        if (rc != XBUS_FRAME_OK) return XBUS_ERR_TOO_LARGE;
    }
    if (plan->body_len) {
        rc = xbus_frame_tlv_append(tlv, payload_len, &used, XB_FIELD_BODY, m->body, plan->body_len);
        if (rc != XBUS_FRAME_OK) return XBUS_ERR_TOO_LARGE;
    }
    if (m->error_code != 0) {
        uint8_t errbuf[8];
        put_i64(errbuf, (int64_t)m->error_code);
        rc = xbus_frame_tlv_append(tlv, payload_len, &used, XB_FIELD_ERROR, errbuf, sizeof(errbuf));
        if (rc != XBUS_FRAME_OK) return XBUS_ERR_TOO_LARGE;
    }
    if (m->timeout_ms != 0) {
        uint8_t tbuf[8];
        put_i64(tbuf, (int64_t)m->timeout_ms);
        rc = xbus_frame_tlv_append(tlv, payload_len, &used, XB_FIELD_TIMEOUT_MS, tbuf,
                                   sizeof(tbuf));
        if (rc != XBUS_FRAME_OK) return XBUS_ERR_TOO_LARGE;
    }
    if (deadline) {
        uint8_t buf[8];
        put_i64(buf, deadline);
        rc = xbus_frame_tlv_append(tlv, payload_len, &used, XB_FIELD_DEADLINE_MS, buf, sizeof(buf));
        if (rc != XBUS_FRAME_OK) return XBUS_ERR_TOO_LARGE;
    }
    if (m->operation_id != NULL) {
        rc = xbus_frame_tlv_append(tlv, payload_len, &used, XB_FIELD_OPERATION_ID,
                                   m->operation_id, plan->id_len);
        if (rc != XBUS_FRAME_OK) return XBUS_ERR_TOO_LARGE;
    }
    if (m->operation_source != NULL) {
        rc = xbus_frame_tlv_append(tlv, payload_len, &used, XB_FIELD_OPERATION_SOURCE,
                                   m->operation_source, plan->source_len);
        if (rc != XBUS_FRAME_OK) return XBUS_ERR_TOO_LARGE;
    }
    return XBUS_OK;
}

xbus_code xb_frame_encode_message(const xbus_message *m, uint8_t *out, size_t out_cap,
                                  size_t *out_len) {
    return xb_frame_encode_message_version(m, XBUS_FRAME_VERSION, out, out_cap, out_len);
}

/* 只索引消息层的单值字段。REGISTER 的 OPS 允许按顺序重复，仍由注册逻辑处理。 */
xbus_code xb_frame_decode_message(const uint8_t *data, size_t data_len, xbus_message *m,
                                  size_t *consumed) {
    return xb_frame_decode_local(data, data_len, m, consumed, NULL);
}

xbus_code xb_frame_decode_local(const uint8_t *data, size_t data_len, xbus_message *m,
                                size_t *consumed, long long *deadline) {
    xb_indexed_frame frame;
    if (!data || !m) return XBUS_ERR_INVALID_ARG;
    if (xb_frame_index(data, data_len, &frame) != XBUS_FRAME_OK) return XBUS_ERR_PROTOCOL;
    xbus_code rc = xb_frame_unpack(&frame, m, deadline);
    if (rc == XBUS_OK && consumed) *consumed = frame.view.header.total_len;
    return rc;
}

xbus_code xb_frame_unpack_borrowed(const xb_indexed_frame *frame, xbus_message *m,
                                   long long *deadline, xb_reactor *r) {
    return xb_message_borrow(frame, m, deadline, r->decode_scratch, sizeof(r->decode_scratch));
}
