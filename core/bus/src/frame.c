// core/bus/src/frame.c — 总线二进制报文帧编解码 (纯 C, 无依赖)
#include "frame_internal.h"

#include <string.h>

static void put_u16(uint8_t *p, uint16_t v) {
    p[0] = (uint8_t)(v >> 8);
    p[1] = (uint8_t)v;
}

static void put_u32(uint8_t *p, uint32_t v) {
    p[0] = (uint8_t)(v >> 24);
    p[1] = (uint8_t)(v >> 16);
    p[2] = (uint8_t)(v >> 8);
    p[3] = (uint8_t)v;
}

void xb_frame_resequence(uint8_t *frame, uint32_t sequence) {
    put_u32(frame + 40, sequence);
}

static void put_u64(uint8_t *p, uint64_t v) {
    p[0] = (uint8_t)(v >> 56);
    p[1] = (uint8_t)(v >> 48);
    p[2] = (uint8_t)(v >> 40);
    p[3] = (uint8_t)(v >> 32);
    p[4] = (uint8_t)(v >> 24);
    p[5] = (uint8_t)(v >> 16);
    p[6] = (uint8_t)(v >> 8);
    p[7] = (uint8_t)v;
}

static uint16_t get_u16(const uint8_t *p) {
    return (uint16_t)(((uint16_t)p[0] << 8) | p[1]);
}

static uint32_t get_u32(const uint8_t *p) {
    return ((uint32_t)p[0] << 24) | ((uint32_t)p[1] << 16) | ((uint32_t)p[2] << 8) | p[3];
}

static uint64_t get_u64(const uint8_t *p) {
    return ((uint64_t)get_u32(p) << 32) | get_u32(p + 4);
}

static int type_valid(uint16_t t) {
    return t == XBUS_FRAME_REQUEST || t == XBUS_FRAME_REPLY || t == XBUS_FRAME_NOTIFY ||
           t == XBUS_FRAME_REGISTER || t == XBUS_FRAME_REGISTER_ACK || t == XBUS_FRAME_READY ||
           t == XBUS_FRAME_PING || t == XBUS_FRAME_PONG ||
           (t >= XBUS_FRAME_STREAM_OPEN && t <= XBUS_FRAME_STREAM_ERROR);
}

static int field_valid(uint16_t type, uint16_t len) {
    if (type == XBUS_FIELD_I64 || type == XBUS_FIELD_U64) return len == 8;
    if (type == XBUS_FIELD_BOOL) return len == 1;
    return 1; /* RAW/STRING/ERROR/业务自定义: 长度由业务解释 */
}

/* payload=0: extension TLV; payload=1: payload 字段 TLV */
static int tlv_valid(const uint8_t *tlv, size_t len, int payload,
                     xb_field_visitor visit, void *ctx) {
    size_t off = 0;
    const int err = payload ? XBUS_FRAME_ERR_PAYLOAD : XBUS_FRAME_ERR_EXT;
    while (off < len) {
        uint16_t type;
        uint16_t value_len;
        if (len - off < XBUS_FRAME_EXT_HEADER_SIZE) return err;
        type = get_u16(tlv + off);
        value_len = get_u16(tlv + off + 2);
        if (type == 0) return err;
        if (payload && !field_valid(type, value_len)) return err;
        off += XBUS_FRAME_EXT_HEADER_SIZE;
        if (len - off < value_len) return err;
        if (visit) visit(ctx, type, tlv + off, value_len);
        off += value_len;
    }
    return XBUS_FRAME_OK;
}

size_t xbus_frame_header_size(void) {
    return XBUS_FRAME_HEADER_SIZE;
}

/* 只写 48B 头。供"TLV 直接写进头后面"的零 scratch 编码路径使用;
 * 校验规则与 xbus_frame_encode 完全一致 (type/flags/reserved/尺寸)。 */
static int frame_write_header_impl(const xbus_frame_header *header, uint16_t version,
                                    size_t ext_len, size_t payload_len, uint8_t *out,
                                    size_t out_cap) {
    size_t total;
    size_t header_len;
    uint16_t flags;

    if (header == NULL || out == NULL) return XBUS_FRAME_ERR_ARG;
    if (version == 0 || version > XBUS_FRAME_VERSION) return XBUS_FRAME_ERR_VERSION;
    if (!type_valid(header->message_type)) return XBUS_FRAME_ERR_TYPE;
    flags = header->flags;
    if ((flags & (uint16_t)~XBUS_FRAME_FLAG_ERROR) != 0) return XBUS_FRAME_ERR_FLAGS;
    if (header->reserved != 0) return XBUS_FRAME_ERR_RESERVED;
    if (ext_len > XBUS_FRAME_MAX_SIZE - XBUS_FRAME_HEADER_SIZE) return XBUS_FRAME_ERR_SIZE;
    if (payload_len > XBUS_FRAME_MAX_SIZE - XBUS_FRAME_HEADER_SIZE - ext_len) {
        return XBUS_FRAME_ERR_SIZE;
    }
    total = XBUS_FRAME_HEADER_SIZE + ext_len + payload_len;
    header_len = XBUS_FRAME_HEADER_SIZE + ext_len;
    if (header_len > 0xFFFFu) return XBUS_FRAME_ERR_SIZE;
    if (out_cap < total) return XBUS_FRAME_ERR_SIZE;

    put_u32(out + 0, XBUS_FRAME_MAGIC);
    put_u16(out + 4, version);
    put_u16(out + 6, (uint16_t)header_len);
    put_u32(out + 8, (uint32_t)total);
    put_u16(out + 12, header->message_type);
    put_u16(out + 14, flags);
    put_u64(out + 16, header->request_id);
    put_u32(out + 24, header->source_id);
    put_u32(out + 28, header->target_id);
    put_u32(out + 32, header->interface_id);
    put_u32(out + 36, header->method_id);
    xb_frame_resequence(out, header->sequence);
    put_u32(out + 44, 0);
    return XBUS_FRAME_OK;
}

int xbus_frame_write_header(const xbus_frame_header *header, size_t ext_len, size_t payload_len,
                            uint8_t *out, size_t out_cap) {
    return frame_write_header_impl(header, XBUS_FRAME_VERSION, ext_len, payload_len, out, out_cap);
}

int xbus_frame_write_header_version(const xbus_frame_header *header, uint16_t version,
                                    size_t ext_len, size_t payload_len, uint8_t *out,
                                    size_t out_cap) {
    return frame_write_header_impl(header, version, ext_len, payload_len, out, out_cap);
}

int xbus_frame_encode(const xbus_frame_header *header, const void *ext, size_t ext_len,
                      const void *payload, size_t payload_len, uint8_t *out, size_t out_cap,
                      size_t *out_len) {
    size_t total;
    size_t header_len;
    int rc;

    if (header == NULL || out == NULL || out_len == NULL) return XBUS_FRAME_ERR_ARG;
    if (ext == NULL && ext_len != 0) return XBUS_FRAME_ERR_ARG;
    if (payload == NULL && payload_len != 0) return XBUS_FRAME_ERR_ARG;
    if (ext_len != 0) {
        rc = tlv_valid((const uint8_t *)ext, ext_len, 0, NULL, NULL);
        if (rc != XBUS_FRAME_OK) return rc;
    }
    if (payload_len != 0) {
        rc = tlv_valid((const uint8_t *)payload, payload_len, 1, NULL, NULL);
        if (rc != XBUS_FRAME_OK) return rc;
    }
    rc = xbus_frame_write_header(header, ext_len, payload_len, out, out_cap);
    if (rc != XBUS_FRAME_OK) return rc;
    total = XBUS_FRAME_HEADER_SIZE + ext_len + payload_len;
    header_len = XBUS_FRAME_HEADER_SIZE + ext_len;
    if (ext_len != 0) memcpy(out + XBUS_FRAME_HEADER_SIZE, ext, ext_len);
    if (payload_len != 0) memcpy(out + header_len, payload, payload_len);
    *out_len = total;
    return XBUS_FRAME_OK;
}

int xbus_frame_encode_version(const xbus_frame_header *header, uint16_t version,
                              const void *ext, size_t ext_len, const void *payload,
                              size_t payload_len, uint8_t *out, size_t out_cap,
                              size_t *out_len) {
    size_t total;
    size_t header_len;
    int rc;

    if (header == NULL || out == NULL || out_len == NULL) return XBUS_FRAME_ERR_ARG;
    if (ext == NULL && ext_len != 0) return XBUS_FRAME_ERR_ARG;
    if (payload == NULL && payload_len != 0) return XBUS_FRAME_ERR_ARG;
    if (ext_len != 0) {
        rc = tlv_valid((const uint8_t *)ext, ext_len, 0, NULL, NULL);
        if (rc != XBUS_FRAME_OK) return rc;
    }
    if (payload_len != 0) {
        rc = tlv_valid((const uint8_t *)payload, payload_len, 1, NULL, NULL);
        if (rc != XBUS_FRAME_OK) return rc;
    }
    rc = frame_write_header_impl(header, version, ext_len, payload_len, out, out_cap);
    if (rc != XBUS_FRAME_OK) return rc;
    total = XBUS_FRAME_HEADER_SIZE + ext_len + payload_len;
    header_len = XBUS_FRAME_HEADER_SIZE + ext_len;
    if (ext_len != 0) memcpy(out + XBUS_FRAME_HEADER_SIZE, ext, ext_len);
    if (payload_len != 0) memcpy(out + header_len, payload, payload_len);
    *out_len = total;
    return XBUS_FRAME_OK;
}

int xbus_frame_decode(const uint8_t *data, size_t data_len, xbus_frame_view *out,
                      size_t *consumed) {
    return xb_frame_decode_visit(data, data_len, out, consumed, NULL, NULL);
}

int xb_frame_decode_visit(const uint8_t *data, size_t data_len, xbus_frame_view *out,
                          size_t *consumed, xb_field_visitor visit, void *ctx) {
    xbus_frame_header header;
    uint16_t header_len;
    uint32_t total_len;
    size_t ext_len;
    size_t payload_len;
    int rc;

    if (data == NULL || out == NULL) return XBUS_FRAME_ERR_ARG;
    if (data_len < XBUS_FRAME_HEADER_SIZE) return XBUS_FRAME_ERR_SIZE;

    memset(&header, 0, sizeof(header));
    header.magic = get_u32(data + 0);
    header.version = get_u16(data + 4);
    header.header_len = get_u16(data + 6);
    header.total_len = get_u32(data + 8);
    header.message_type = get_u16(data + 12);
    header.flags = get_u16(data + 14);
    header.request_id = get_u64(data + 16);
    header.source_id = get_u32(data + 24);
    header.target_id = get_u32(data + 28);
    header.interface_id = get_u32(data + 32);
    header.method_id = get_u32(data + 36);
    header.sequence = get_u32(data + 40);
    header.reserved = get_u32(data + 44);

    if (header.magic != XBUS_FRAME_MAGIC) return XBUS_FRAME_ERR_MAGIC;
    if (header.version == 0 || header.version > XBUS_FRAME_VERSION) return XBUS_FRAME_ERR_VERSION;
    /* 下限 1、上限当前版本; 与对端协商值的一致性由连接层校验 (dispatch/reader) */
    if (!type_valid(header.message_type)) return XBUS_FRAME_ERR_TYPE;
    if ((header.flags & (uint16_t)~XBUS_FRAME_FLAG_ERROR) != 0) return XBUS_FRAME_ERR_FLAGS;
    if (header.reserved != 0) return XBUS_FRAME_ERR_RESERVED;

    header_len = header.header_len;
    total_len = header.total_len;
    rc = xb_frame_check_lengths(header_len, total_len);
    if (rc != XBUS_FRAME_OK) return rc;
    if (total_len > data_len) return XBUS_FRAME_ERR_SIZE;

    ext_len = (size_t)(header_len - XBUS_FRAME_HEADER_SIZE);
    payload_len = (size_t)(total_len - header_len);
    if (ext_len != 0) {
        rc = tlv_valid(data + XBUS_FRAME_HEADER_SIZE, ext_len, 0, NULL, NULL);
        if (rc != XBUS_FRAME_OK) return rc;
    }
    if (payload_len != 0) {
        rc = tlv_valid(data + header_len, payload_len, 1, visit, ctx);
        if (rc != XBUS_FRAME_OK) return rc;
    }
    out->header = header;
    out->ext = data + XBUS_FRAME_HEADER_SIZE;
    out->ext_len = ext_len;
    out->payload = data + header_len;
    out->payload_len = payload_len;
    if (consumed != NULL) *consumed = total_len;
    return XBUS_FRAME_OK;
}

const uint8_t *xbus_frame_find_ext(const xbus_frame_view *view, uint16_t type, size_t *len) {
    size_t off = 0;
    if (view == NULL) return NULL;
    while (off < view->ext_len) {
        uint16_t t;
        uint16_t value_len;
        if (view->ext_len - off < XBUS_FRAME_EXT_HEADER_SIZE) return NULL;
        t = get_u16(view->ext + off);
        value_len = get_u16(view->ext + off + 2);
        off += XBUS_FRAME_EXT_HEADER_SIZE;
        if (view->ext_len - off < value_len) return NULL;
        if (t == type) {
            if (len != NULL) *len = value_len;
            return view->ext + off;
        }
        off += value_len;
    }
    return NULL;
}

const uint8_t *xbus_frame_payload_find(const xbus_frame_view *view, uint16_t type, size_t *len) {
    size_t off = 0;
    if (view == NULL) return NULL;
    while (off < view->payload_len) {
        uint16_t t;
        uint16_t value_len;
        if (view->payload_len - off < XBUS_FRAME_EXT_HEADER_SIZE) return NULL;
        t = get_u16(view->payload + off);
        value_len = get_u16(view->payload + off + 2);
        off += XBUS_FRAME_EXT_HEADER_SIZE;
        if (view->payload_len - off < value_len) return NULL;
        if (t == type) {
            if (len != NULL) *len = value_len;
            return view->payload + off;
        }
        off += value_len;
    }
    return NULL;
}

const uint8_t *xbus_frame_payload_iter(const xbus_frame_view *view, uint16_t type,
                                       size_t *cursor, size_t *len) {
    size_t off;
    if (view == NULL || cursor == NULL) return NULL;
    off = *cursor;
    while (off < view->payload_len) {
        uint16_t t;
        uint16_t value_len;
        if (view->payload_len - off < XBUS_FRAME_EXT_HEADER_SIZE) return NULL;
        t = get_u16(view->payload + off);
        value_len = get_u16(view->payload + off + 2);
        off += XBUS_FRAME_EXT_HEADER_SIZE;
        if (view->payload_len - off < value_len) return NULL;
        if (t == type) {
            *cursor = off + value_len;
            if (len != NULL) *len = value_len;
            return view->payload + off;
        }
        off += value_len;
    }
    return NULL;
}

int xbus_frame_tlv_append(uint8_t *buf, size_t buf_cap, size_t *used, uint16_t type,
                          const void *value, size_t value_len) {
    size_t need;
    if (buf == NULL || used == NULL) return XBUS_FRAME_ERR_ARG;
    if (value == NULL && value_len != 0) return XBUS_FRAME_ERR_ARG;
    if (type == 0 || value_len > 0xFFFFu) return XBUS_FRAME_ERR_EXT;
    if (*used > buf_cap) return XBUS_FRAME_ERR_SIZE;
    need = XBUS_FRAME_EXT_HEADER_SIZE + value_len;
    if (need > buf_cap - *used) return XBUS_FRAME_ERR_SIZE;
    put_u16(buf + *used, type);
    put_u16(buf + *used + 2, (uint16_t)value_len);
    if (value_len != 0) memcpy(buf + *used + XBUS_FRAME_EXT_HEADER_SIZE, value, value_len);
    *used += need;
    return XBUS_FRAME_OK;
}

const char *xbus_frame_strerror(int code) {
    switch (code) {
    case XBUS_FRAME_OK: return "ok";
    case XBUS_FRAME_ERR_ARG: return "invalid argument";
    case XBUS_FRAME_ERR_SIZE: return "size mismatch or truncated";
    case XBUS_FRAME_ERR_MAGIC: return "bad magic";
    case XBUS_FRAME_ERR_VERSION: return "unsupported version";
    case XBUS_FRAME_ERR_HEADER: return "bad header_len";
    case XBUS_FRAME_ERR_TOTAL: return "bad total_len";
    case XBUS_FRAME_ERR_EXT: return "malformed extension TLV";
    case XBUS_FRAME_ERR_FLAGS: return "unknown flags";
    case XBUS_FRAME_ERR_RESERVED: return "reserved field must be 0";
    case XBUS_FRAME_ERR_TYPE: return "unknown message_type";
    case XBUS_FRAME_ERR_PAYLOAD: return "malformed payload TLV";
    default: return "unknown error";
    }
}
