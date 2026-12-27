#include "parser.h"
#include "../frame_internal.h"
#include "cJSON.h"
#include <string.h>

xb_parse_result xb_parse_line(const char *data, size_t available, size_t *size) {
    *size = 0;
    const char *nl = available ? memchr(data, '\n', available) : NULL;
    if (!nl) return available > XBUS_MAX_MESSAGE ? XB_PARSE_OVERSIZE : XB_PARSE_MORE;
    if ((size_t)(nl - data) > XBUS_MAX_MESSAGE) return XB_PARSE_OVERSIZE;
    *size = (size_t)(nl - data) + 1;
    return XB_PARSE_READY;
}

xb_parse_result xb_parse_frame(const uint8_t *data, size_t available, size_t *size) {
    *size = 0;
    if (available && data[0] != (uint8_t)(XBUS_FRAME_MAGIC >> 24)) return XB_PARSE_INVALID;
    if (available < XBUS_FRAME_HEADER_SIZE) return XB_PARSE_MORE;
    /* 等待完整帧前只读长度，版本、类型和 TLV 在建索引时统一校验。 */
    uint16_t header = (uint16_t)((data[6] << 8) | data[7]);
    uint32_t total = ((uint32_t)data[8] << 24) | ((uint32_t)data[9] << 16) |
                     ((uint32_t)data[10] << 8) | data[11];
    if (xb_frame_check_lengths(header, total) != XBUS_FRAME_OK || total > XBUS_MAX_MESSAGE)
        return XB_PARSE_INVALID;
    if (available < total) return XB_PARSE_MORE;
    *size = total;
    return XB_PARSE_READY;
}

static void index_field(void *ctx, uint16_t type, const uint8_t *data, size_t len) {
    xb_indexed_frame *frame = ctx;
    switch (type) {
    case XB_FIELD_SRC:
    case XB_FIELD_DST:
    case XB_FIELD_OP:
    case XB_FIELD_BODY:
    case XB_FIELD_ERROR:
    case XB_FIELD_TIMEOUT_MS:
    case XB_FIELD_OPERATION_ID:
    case XB_FIELD_OPERATION_SOURCE:
    case XB_FIELD_DEADLINE_MS:
        break;
    default:
        return;
    }
    xb_field_view *field = &frame->fields[type - XB_FIELD_SRC];
    if (field->data) frame->duplicate = 1;
    else *field = (xb_field_view){data, len};
}

int xb_frame_index(const uint8_t *data, size_t len, xb_indexed_frame *frame) {
    if (!frame) return XBUS_FRAME_ERR_ARG;
    memset(frame, 0, sizeof(*frame));
    int rc = xb_frame_decode_visit(data, len, &frame->view, NULL, index_field, frame);
    if (rc != XBUS_FRAME_OK) memset(frame, 0, sizeof(*frame));
    return rc;
}

/* 解析统一出口 (便于将来换解析器/加指标)。
 * 不再加锁: vendored cJSON 的 global_error 已改线程局部 (见 third_party/cJSON/cJSON.c
 * 顶部注释), 并发 parse/print 没有共享可变状态, 锁不再保护任何东西。 */
cJSON *xb_json_parse(const char *text) {
    return cJSON_Parse(text);
}

/* 只需要判断正文是否为 JSON 时，常见值可直接扫描，不分配 cJSON 节点。
 * 未识别的写法、Unicode 转义及深层嵌套都交回原解析器，保持既有兼容范围。 */
static const char *skip_space(const char *p) {
    while (*p == ' ' || *p == '\t' || *p == '\r' || *p == '\n') ++p;
    return p;
}

static const char *scan_string(const char *p) {
    if (*p++ != '"') return NULL;
    while (*p != '"') {
        if ((unsigned char)*p < 0x20) return NULL;
        if (*p++ == '\\') {
            if (!*p || !strchr("\"\\/bfnrt", *p)) return NULL;
            ++p;
        }
    }
    return p + 1;
}

static const char *scan_value(const char *p, unsigned depth) {
    if (*p == '{' || *p == '[') {
        if (depth >= 32 || depth >= CJSON_NESTING_LIMIT) return NULL;
        const char end = *p == '{' ? '}' : ']';
        p = skip_space(p + 1);
        if (*p == end) return p + 1;
        for (;;) {
            if (end == '}') {
                p = scan_string(p);
                if (!p || *(p = skip_space(p)) != ':') return NULL;
                p = skip_space(p + 1);
            }
            p = scan_value(p, depth + 1);
            if (!p) return NULL;
            p = skip_space(p);
            if (*p == end) return p + 1;
            if (*p != ',') return NULL;
            p = skip_space(p + 1);
        }
    }
    if (*p == '"') return scan_string(p);
    if (*p == 't') return strncmp(p, "true", 4) ? NULL : p + 4;
    if (*p == 'f') return strncmp(p, "false", 5) ? NULL : p + 5;
    if (*p == 'n') return strncmp(p, "null", 4) ? NULL : p + 4;
    if (*p == '-') ++p;
    if (*p < '0' || *p > '9') return NULL;
    if (*p++ != '0') while (*p >= '0' && *p <= '9') ++p;
    if (*p == '.') {
        ++p;
        if (*p < '0' || *p > '9') return NULL;
        do { ++p; } while (*p >= '0' && *p <= '9');
    }
    if (*p == 'e' || *p == 'E') {
        ++p;
        if (*p == '+' || *p == '-') ++p;
        if (*p < '0' || *p > '9') return NULL;
        do { ++p; } while (*p >= '0' && *p <= '9');
    }
    return p;
}

int xb_body_is_json(const char *body) {
    cJSON *item;
    if (!body || body[0] == '\0') return 1;
    const char *end = scan_value(skip_space(body), 0);
    if (end && !*skip_space(end)) return 1;
    item = xb_json_parse(body);
    if (!item) return 0;
    cJSON_Delete(item);
    return 1;
}
