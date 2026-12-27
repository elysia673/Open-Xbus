#include "message.h"
#include "../bus_local.h"
#include <limits.h>
#include <stdlib.h>
#include <string.h>

void xbus_message_init(xbus_message *m) {
    if (!m) return;
    memset(m, 0, sizeof(*m));
    m->kind = XBUS_REQUEST;
}

void xbus_message_free(xbus_message *m) {
    if (!m) return;
    free(m->src);
    free(m->dst);
    free(m->op);
    free(m->body);
    free(m->operation_id);
    free(m->operation_source);
    memset(m, 0, sizeof(*m));
    m->kind = XBUS_REQUEST;
}

void xb_message_reset(xbus_message *m) { xbus_message_free(m); }

typedef struct {
    char *next;
    size_t left;
} text_space;

static char *dup_bytes(const uint8_t *data, size_t len, text_space *space) {
    char *out;
    if (space) {
        if (len >= space->left) return NULL;
        out = space->next;
        space->next += len + 1;
        space->left -= len + 1;
    } else {
        out = malloc(len + 1);
        if (!out) return NULL;
    }
    if (len != 0) memcpy(out, data, len);
    out[len] = '\0';
    return out;
}

static int64_t get_i64(const uint8_t *p) {
    uint64_t u = ((uint64_t)p[0] << 56) | ((uint64_t)p[1] << 48) | ((uint64_t)p[2] << 40) |
                 ((uint64_t)p[3] << 32) | ((uint64_t)p[4] << 24) | ((uint64_t)p[5] << 16) |
                 ((uint64_t)p[6] << 8) | (uint64_t)p[7];
    return (int64_t)u;
}

/* 名字类字段 (src/dst/op) 的线上校验: 与 channel 侧 validate_name/validate_op 及
 * 构造侧 set_target_body 的长度校验对齐。二进制帧是对等入口, 不校验就会放进 4KB 长的
 * dst (JSON/REST 入口按 XB_NAME_MAX 拒), 各入口规则必须一致。
 * allow_dot: op 可以带 '.', 模块名不行。 */
static int name_bytes_ok(const uint8_t *v, size_t len, int allow_dot) {
    size_t i;
    if (len == 0 || len > XB_NAME_MAX) return 0;
    for (i = 0; i < len; ++i) {
        if (v[i] <= 0x20 || v[i] == 0x7f) return 0;
        if (!allow_dot && v[i] == '.') return 0;
    }
    return 1;
}

static int operation_bytes_ok(const uint8_t *v, size_t len) {
    size_t i;
    if (len == 0 || len > XBUS_OPERATION_ID_MAX) return 0;
    for (i = 0; i < len; ++i) {
        if (v[i] <= 0x20 || v[i] == 0x7f) return 0;
    }
    return 1;
}

int xb_operation_text_ok(const char *text) {
    return text && operation_bytes_ok((const uint8_t *)text, strlen(text));
}

int xb_op_name_ok(const char *name) {
    return name && name_bytes_ok((const uint8_t *)name, strlen(name), 1);
}

int xb_module_name_ok(const char *name) {
    return name && name_bytes_ok((const uint8_t *)name, strlen(name), 0);
}

/* 先复制整组新字段。允许调用方传入 m 本身的字段，失败时旧消息仍然有效。 */
static xbus_code replace_target(xbus_message *m, const char *dst, const char *op, const char *body) {
    char *target = strdup(dst), *verb = strdup(op), *payload = body ? strdup(body) : NULL;
    if (!target || !verb || (body && !payload)) {
        free(target);
        free(verb);
        free(payload);
        return XBUS_ERR_INTERNAL;
    }
    free(m->dst);
    free(m->op);
    free(m->body);
    m->dst = target;
    m->op = verb;
    m->body = payload;
    return XBUS_OK;
}

static xbus_code set_target_body(xbus_message *m, int kind, const char *dst, const char *op,
                                 const char *body) {
    if (!m || !dst || !op || dst[0] == '\0' || op[0] == '\0') return XBUS_ERR_INVALID_ARG;
    if (strlen(dst) > XB_NAME_MAX || strlen(op) > XB_NAME_MAX) return XBUS_ERR_INVALID_ARG;
    if (!xb_body_is_json(body)) return XBUS_ERR_INVALID_ARG;
    xbus_code rc = replace_target(m, dst, op, body);
    if (rc != XBUS_OK) return rc;
    m->kind = kind;
    m->req_id = 0;
    m->error_code = 0;
    free(m->operation_id);
    free(m->operation_source);
    m->operation_id = NULL;
    m->operation_source = NULL;
    return XBUS_OK;
}

xbus_code xbus_message_request(xbus_message *m, const char *dst, const char *op,
                               const char *body_json) {
    return set_target_body(m, XBUS_REQUEST, dst, op, body_json);
}

xbus_code xbus_message_notify(xbus_message *m, const char *dst, const char *op,
                              const char *body_json) {
    return set_target_body(m, XBUS_NOTIFY, dst, op, body_json);
}

xbus_code xbus_message_set_body(xbus_message *m, const char *body_json) {
    if (!m) return XBUS_ERR_INVALID_ARG;
    if (!xb_body_is_json(body_json)) return XBUS_ERR_INVALID_ARG;
    char *body = body_json ? strdup(body_json) : NULL;
    if (body_json && !body) return XBUS_ERR_INTERNAL;
    free(m->body);
    m->body = body;
    return XBUS_OK;
}

xbus_code xbus_message_set_operation(xbus_message *m, const char *operation_id,
                                     const char *source) {
    if (!m || !xb_operation_text_ok(operation_id) ||
        (source != NULL && !xb_operation_text_ok(source)))
        return XBUS_ERR_INVALID_ARG;
    char *id = strdup(operation_id), *origin = source ? strdup(source) : NULL;
    if (!id || (source && !origin)) {
        free(id);
        free(origin);
        return XBUS_ERR_INTERNAL;
    }
    free(m->operation_id);
    free(m->operation_source);
    m->operation_id = id;
    m->operation_source = origin;
    return XBUS_OK;
}

xbus_code xb_frame_prepare(const xbus_message *m, long long deadline,
                           const xb_field_view *validated_body, xb_frame_plan *plan) {
    size_t payload_len = 0;
    *plan = (xb_frame_plan){.msg = m, .deadline = deadline};
    plan->src_len = m->src ? strlen(m->src) : 0;
    plan->dst_len = m->dst ? strlen(m->dst) : 0;
    plan->op_len = m->op ? strlen(m->op) : 0;
    const int raw = m->kind == XBUS_STREAM_DATA;
    plan->body_len = raw ? m->chunk_len : (m->body ? strlen(m->body) : 0);
    if (raw && (!m->body || !m->chunk_len || m->chunk_len > XBUS_STREAM_CHUNK))
        return XBUS_ERR_INVALID_ARG;
    plan->id_len = m->operation_id ? strlen(m->operation_id) : 0;
    plan->source_len = m->operation_source ? strlen(m->operation_source) : 0;
    if (deadline && (deadline < 0 || (m->kind != XBUS_REQUEST && m->kind != XBUS_STREAM_OPEN) || !m->timeout_ms ||
                     m->timeout_ms == XB_TIMEOUT_INFINITE)) return XBUS_ERR_INVALID_ARG;
    /* 编码入口与解码同规则 (name_bytes_ok/xb_body_is_json), 非法消息在源头就失败,
     * 不把问题推迟到网络对端 (对端 strict 解码会拒收, 报错方却是无辜的)。 */
    if (plan->src_len &&
        !name_bytes_ok((const uint8_t *)m->src, plan->src_len, 0))
        return XBUS_ERR_INVALID_ARG;
    if (plan->dst_len &&
        !name_bytes_ok((const uint8_t *)m->dst, plan->dst_len, 0))
        return XBUS_ERR_INVALID_ARG;
    if (plan->op_len && !name_bytes_ok((const uint8_t *)m->op, plan->op_len, 1))
        return XBUS_ERR_INVALID_ARG;
    /* 普通可写副本仍与原帧逐字节比较。SDK 只读正文与视图是同一块存储。 */
    if (!raw && plan->body_len) {
        const int same = validated_body && validated_body->data && validated_body->len == plan->body_len &&
                         (validated_body->data == (const uint8_t *)m->body ||
                          !memcmp(m->body, validated_body->data, plan->body_len));
        if (!same && !xb_body_is_json(m->body)) return XBUS_ERR_INVALID_ARG;
    }
    if ((m->operation_id != NULL && !xb_operation_text_ok(m->operation_id)) ||
        (m->operation_source != NULL && !xb_operation_text_ok(m->operation_source)))
        return XBUS_ERR_INVALID_ARG;
    if (plan->src_len) payload_len += XBUS_FRAME_EXT_HEADER_SIZE + plan->src_len;
    if (plan->dst_len) payload_len += XBUS_FRAME_EXT_HEADER_SIZE + plan->dst_len;
    if (plan->op_len) payload_len += XBUS_FRAME_EXT_HEADER_SIZE + plan->op_len;
    if (plan->body_len) payload_len += XBUS_FRAME_EXT_HEADER_SIZE + plan->body_len;
    if (m->error_code != 0) payload_len += XBUS_FRAME_EXT_HEADER_SIZE + 8;
    if (deadline) payload_len += XBUS_FRAME_EXT_HEADER_SIZE + 8;
    if (m->timeout_ms != 0) payload_len += XBUS_FRAME_EXT_HEADER_SIZE + 8;
    if (m->operation_id != NULL)
        payload_len += XBUS_FRAME_EXT_HEADER_SIZE + plan->id_len;
    if (m->operation_source != NULL)
        payload_len += XBUS_FRAME_EXT_HEADER_SIZE + plan->source_len;

    xbus_frame_header *header = &plan->header;
    switch (m->kind) {
    case XBUS_STREAM_OPEN: header->message_type = XBUS_FRAME_STREAM_OPEN; break;
    case XBUS_STREAM_DATA: header->message_type = XBUS_FRAME_STREAM_DATA; break;
    case XBUS_STREAM_WINDOW: header->message_type = XBUS_FRAME_STREAM_WINDOW; break;
    case XBUS_STREAM_END: header->message_type = XBUS_FRAME_STREAM_END; break;
    case XBUS_STREAM_CANCEL: header->message_type = XBUS_FRAME_STREAM_CANCEL; break;
    case XBUS_STREAM_ERROR: header->message_type = XBUS_FRAME_STREAM_ERROR; break;
    case XBUS_REQUEST: header->message_type = XBUS_FRAME_REQUEST; break;
    case XBUS_REPLY: header->message_type = XBUS_FRAME_REPLY; break;
    case XBUS_NOTIFY: header->message_type = XBUS_FRAME_NOTIFY; break;
    case XBUS_REGISTER: header->message_type = XBUS_FRAME_REGISTER; break;
    case XBUS_REGISTER_ACK: header->message_type = XBUS_FRAME_REGISTER_ACK; break;
    case XBUS_PING: header->message_type = XBUS_FRAME_PING; break;
    case XBUS_PONG: header->message_type = XBUS_FRAME_PONG; break;
    default: return XBUS_ERR_INVALID_ARG;
    }
    header->request_id = m->req_id;
    header->flags = m->error_code != 0 ? XBUS_FRAME_FLAG_ERROR : 0;
    header->source_id = m->src_id;
    header->target_id = m->dst_id;
    header->interface_id = m->kind >= XBUS_STREAM_OPEN ? m->stream_value : 0;
    header->method_id = m->method_id;
    header->sequence = m->sequence;

    if (payload_len > XBUS_FRAME_MAX_SIZE - XBUS_FRAME_HEADER_SIZE) return XBUS_ERR_TOO_LARGE;
    plan->len = XBUS_FRAME_HEADER_SIZE + payload_len;
    return XBUS_OK;
}

static xbus_code take_text(const xb_indexed_frame *frame, uint16_t type, char **dst,
                           text_space *space) {
    const xb_field_view field = frame->fields[type - XB_FIELD_SRC];
    if (!field.data) return XBUS_OK;
    if (type == XB_FIELD_OPERATION_ID || type == XB_FIELD_OPERATION_SOURCE) {
        if (!operation_bytes_ok(field.data, field.len)) return XBUS_ERR_PROTOCOL;
    } else if (!name_bytes_ok(field.data, field.len, type == XB_FIELD_OP)) {
        return XBUS_ERR_PROTOCOL;
    }
    *dst = dup_bytes(field.data, field.len, space);
    return *dst ? XBUS_OK : XBUS_ERR_INTERNAL;
}

static xbus_code unpack(const xb_indexed_frame *frame, xbus_message *m, long long *deadline,
                        text_space *space, const uint8_t **chunk) {
    const xbus_frame_header *header = &frame->view.header;
    switch (header->message_type) {
    case XBUS_FRAME_STREAM_OPEN: m->kind = XBUS_STREAM_OPEN; break;
    case XBUS_FRAME_STREAM_DATA: m->kind = XBUS_STREAM_DATA; break;
    case XBUS_FRAME_STREAM_WINDOW: m->kind = XBUS_STREAM_WINDOW; break;
    case XBUS_FRAME_STREAM_END: m->kind = XBUS_STREAM_END; break;
    case XBUS_FRAME_STREAM_CANCEL: m->kind = XBUS_STREAM_CANCEL; break;
    case XBUS_FRAME_STREAM_ERROR: m->kind = XBUS_STREAM_ERROR; break;
    case XBUS_FRAME_REQUEST: m->kind = XBUS_REQUEST; break;
    case XBUS_FRAME_REPLY: m->kind = XBUS_REPLY; break;
    case XBUS_FRAME_NOTIFY: m->kind = XBUS_NOTIFY; break;
    case XBUS_FRAME_REGISTER: m->kind = XBUS_REGISTER; break;
    case XBUS_FRAME_REGISTER_ACK: m->kind = XBUS_REGISTER_ACK; break;
    case XBUS_FRAME_PING: m->kind = XBUS_PING; break;
    case XBUS_FRAME_PONG: m->kind = XBUS_PONG; break;
    default: return XBUS_ERR_PROTOCOL;
    }
    if (m->kind >= XBUS_STREAM_OPEN) {
        m->stream_value = header->interface_id;
        if (!header->request_id) return XBUS_ERR_PROTOCOL;
    }
    m->req_id = header->request_id;
    m->src_id = header->source_id;
    m->dst_id = header->target_id;
    m->method_id = header->method_id;
    m->sequence = header->sequence;

    xbus_code rc = take_text(frame, XB_FIELD_SRC, &m->src, space);
    if (rc == XBUS_OK) rc = take_text(frame, XB_FIELD_DST, &m->dst, space);
    if (rc == XBUS_OK) rc = take_text(frame, XB_FIELD_OP, &m->op, space);
    if (rc == XBUS_OK) rc = take_text(frame, XB_FIELD_OPERATION_ID, &m->operation_id, space);
    if (rc == XBUS_OK) rc = take_text(frame, XB_FIELD_OPERATION_SOURCE, &m->operation_source, space);
    if (rc != XBUS_OK) return rc;

    const xb_field_view body = frame->fields[XB_FIELD_BODY - XB_FIELD_SRC];
    /* DATA 按长度读取，内部同步消费者不需要带 NUL 的临时副本。 */
    if (body.data && !(chunk && m->kind == XBUS_STREAM_DATA)) {
        m->body = dup_bytes(body.data, body.len, space);
        if (!m->body) return XBUS_ERR_INTERNAL;
    }

    const xb_field_view error = frame->fields[XB_FIELD_ERROR - XB_FIELD_SRC];
    if (error.data) {
        if (error.len != 8) return XBUS_ERR_PROTOCOL;
        int64_t ec = get_i64(error.data);
        if (ec < INT_MIN || ec > INT_MAX) return XBUS_ERR_PROTOCOL;
        m->error_code = (int)ec;
    }

    const xb_field_view timeout = frame->fields[XB_FIELD_TIMEOUT_MS - XB_FIELD_SRC];
    if (timeout.data) {
        if (timeout.len != 8) return XBUS_ERR_PROTOCOL;
        int64_t tv = get_i64(timeout.data);
        if (tv < 0 || tv > (int64_t)UINT32_MAX) {
            return XBUS_ERR_PROTOCOL;
        }
        m->timeout_ms = (uint32_t)tv;
    }

    if (((header->flags & XBUS_FRAME_FLAG_ERROR) != 0) != (m->error_code != 0)) {
        return XBUS_ERR_PROTOCOL;
    }
    if (m->kind == XBUS_STREAM_DATA) {
        if (!body.len || body.len > XBUS_STREAM_CHUNK) return XBUS_ERR_PROTOCOL;
        m->chunk_len = (uint32_t)body.len;
    } else if (m->body && (memchr(m->body, 0, body.len) || !xb_body_is_json(m->body))) {
        return XBUS_ERR_PROTOCOL;
    }
    const xb_field_view limit = frame->fields[XB_FIELD_DEADLINE_MS - XB_FIELD_SRC];
    if (m->kind >= XBUS_STREAM_OPEN) {
        if (m->kind == XBUS_STREAM_OPEN) {
            if (m->stream_value > XBUS_ASSEMBLY_MAX || (m->stream_value && m->body) ||
                (!m->stream_value && (m->error_code || m->operation_id || m->operation_source)))
                return XBUS_ERR_PROTOCOL;
        } else if (m->timeout_ms || m->op || m->operation_source || m->operation_id ||
                   (m->body && m->kind != XBUS_STREAM_DATA) ||
                   ((m->kind == XBUS_STREAM_ERROR) != (m->error_code != 0)) ||
                   (m->kind == XBUS_STREAM_WINDOW &&
                    (!m->stream_value || m->stream_value > XBUS_STREAM_WINDOW_BYTES))) {
            return XBUS_ERR_PROTOCOL;
        }
    }
    const int finite = (m->kind == XBUS_REQUEST || m->kind == XBUS_STREAM_OPEN) &&
                       m->timeout_ms && m->timeout_ms != XB_TIMEOUT_INFINITE;
    if (limit.data && (!finite || limit.len != 8 || get_i64(limit.data) <= 0)) {
        return XBUS_ERR_PROTOCOL;
    }
    if (deadline) {
        /* 老客户端仅有相对预算，从首次解码开始计时。新字段只能缩短预算。 */
        *deadline = finite ? xb_now_ms() + m->timeout_ms : 0;
        if (limit.data && get_i64(limit.data) < *deadline) *deadline = get_i64(limit.data);
    }
    if (chunk && m->kind == XBUS_STREAM_DATA) *chunk = body.data;
    return XBUS_OK;
}

xbus_code xb_frame_unpack(const xb_indexed_frame *frame, xbus_message *m, long long *deadline) {
    return xb_frame_unpack_stream(frame, m, deadline, NULL);
}

xbus_code xb_frame_unpack_stream(const xb_indexed_frame *frame, xbus_message *m,
                                 long long *deadline, const uint8_t **chunk) {
    if (chunk) *chunk = NULL;
    if (!frame || !m) return XBUS_ERR_INVALID_ARG;
    if (frame->duplicate) return XBUS_ERR_PROTOCOL;
    xb_message_reset(m);
    xbus_code rc = unpack(frame, m, deadline, NULL, chunk);
    if (rc != XBUS_OK) xbus_message_free(m);
    return rc;
}

xbus_code xb_message_borrow(const xb_indexed_frame *frame, xbus_message *m,
                            long long *deadline, char *scratch, size_t capacity) {
    if (!frame || !m || !scratch) return XBUS_ERR_INVALID_ARG;
    text_space space = {scratch, capacity};
    if (frame->duplicate) return XBUS_ERR_PROTOCOL;
    xbus_message_init(m);
    const uint8_t *chunk = NULL;
    xbus_code rc = unpack(frame, m, deadline, &space, &chunk);
    /* route_stream 在下一次读之前同步编码到目标队列，绝不保留原帧指针。 */
    if (rc != XBUS_OK) xbus_message_init(m);
    else if (chunk) m->body = (char *)chunk;
    return rc;
}
