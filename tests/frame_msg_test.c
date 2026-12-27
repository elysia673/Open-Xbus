/* examples/bus/frame_msg_test.c — xbus_message <-> 二进制帧 (TLV payload) 自检
 *
 * bus_frame_msg.c 是"线上字节 <-> 内存结构"的信任边界: 对端可以给任意 TLV。
 * 覆盖: 字段往返、error_code 的 i64->int 范围检查、ERROR flag 与 ERROR 字段一致性、
 *       名字类字段 (src/dst/op) 的长度与字符校验、body 必须是合法 JSON。
 *
 * 退出码: 0 = 全部通过, 1 = 有失败
 */
#include "bus_internal.h"

#include <stdio.h>
#include <string.h>

static int g_ok = 0;
static int g_bad = 0;

static void check(int cond, const char *what) {
    if (cond) {
        ++g_ok;
        printf("[frame-msg-test] ok   %s\n", what);
    } else {
        ++g_bad;
        printf("[frame-msg-test] FAIL %s\n", what);
    }
}

/* 按 kind/req_id/error_code + 若干名字字段拼一帧; 返回帧长 (0 = 失败) */
static size_t build_frame(uint8_t *out, size_t cap, int kind, uint64_t req_id,
                          const char *src, const char *dst, const char *op, const char *body,
                          int has_error, int64_t error_i64, int force_flags) {
    uint8_t payload[XBUS_MAX_MESSAGE];
    size_t used = 0;
    xbus_frame_header h;
    size_t len = 0;

    if (src) xbus_frame_tlv_append(payload, sizeof(payload), &used, XB_FIELD_SRC, src, strlen(src));
    if (dst) xbus_frame_tlv_append(payload, sizeof(payload), &used, XB_FIELD_DST, dst, strlen(dst));
    if (op) xbus_frame_tlv_append(payload, sizeof(payload), &used, XB_FIELD_OP, op, strlen(op));
    if (body) xbus_frame_tlv_append(payload, sizeof(payload), &used, XB_FIELD_BODY, body, strlen(body));
    if (has_error) {
        uint8_t eb[8];
        uint64_t u = (uint64_t)error_i64;
        int i;
        for (i = 0; i < 8; ++i) eb[i] = (uint8_t)(u >> (56 - 8 * i));
        xbus_frame_tlv_append(payload, sizeof(payload), &used, XB_FIELD_ERROR, eb, sizeof(eb));
    }
    memset(&h, 0, sizeof(h));
    h.message_type = (uint16_t)kind;
    h.request_id = req_id;
    if (force_flags >= 0) {
        h.flags = (uint16_t)force_flags;
    } else {
        h.flags = has_error ? XBUS_FRAME_FLAG_ERROR : 0;
    }
    if (xbus_frame_encode(&h, NULL, 0, payload, used, out, cap, &len) != XBUS_FRAME_OK) return 0;
    return len;
}

/* 结构层保留 request_id，单值字段重复由消息层拒绝。 */
static void check_indexed_fields(void) {
    static const uint16_t types[] = {
        XB_FIELD_SRC, XB_FIELD_DST, XB_FIELD_OP, XB_FIELD_BODY, XB_FIELD_ERROR,
        XB_FIELD_TIMEOUT_MS, XB_FIELD_DEADLINE_MS, XB_FIELD_OPERATION_ID, XB_FIELD_OPERATION_SOURCE
    };
    uint8_t payload[128], buf[256];
    xbus_frame_header h = {.message_type = XBUS_FRAME_REQUEST, .request_id = 42};
    xbus_message msg = {0};
    size_t len = 0, used = 0;
    for (size_t i = 0; i < sizeof(types) / sizeof(types[0]); ++i) {
        used = 0;
        xbus_frame_tlv_append(payload, sizeof(payload), &used, types[i], NULL, 0);
        xbus_frame_tlv_append(payload, sizeof(payload), &used, 0x7fff, "x", 1);
        xbus_frame_tlv_append(payload, sizeof(payload), &used, types[i], NULL, 0);
        xb_indexed_frame frame;
        size_t consumed = 123;
        check(xbus_frame_encode(&h, NULL, 0, payload, used, buf, sizeof(buf), &len) == XBUS_FRAME_OK &&
                  xb_frame_index(buf, len, &frame) == XBUS_FRAME_OK && frame.duplicate &&
                  frame.view.header.request_id == 42 &&
                  xb_frame_decode_message(buf, len, &msg, &consumed) == XBUS_ERR_PROTOCOL &&
                  consumed == 123, "重复单值字段（含零长度）不能丢失请求 ID 或推进 consumed");
    }

    used = 0;
    h.message_type = XBUS_FRAME_REGISTER;
    xbus_frame_tlv_append(payload, sizeof(payload), &used, XB_FIELD_OPS, "read", 4);
    xbus_frame_tlv_append(payload, sizeof(payload), &used, 0x7fff, NULL, 0);
    xbus_frame_tlv_append(payload, sizeof(payload), &used, XB_FIELD_OPS, "write", 5);
    xbus_frame_tlv_append(payload, sizeof(payload), &used, 0x7fff, NULL, 0);
    xb_indexed_frame registration;
    int ok = xbus_frame_encode(&h, NULL, 0, payload, used, buf, sizeof(buf), &len) == XBUS_FRAME_OK &&
             xb_frame_index(buf, len, &registration) == XBUS_FRAME_OK &&
             xb_frame_unpack(&registration, &msg, NULL) == XBUS_OK;
    check(ok, "REGISTER 允许多个 OPS 并忽略未知字段");
    if (ok) {
        size_t cursor = 0, n = 0;
        const uint8_t *op = xbus_frame_payload_iter(&registration.view, XB_FIELD_OPS, &cursor, &n);
        check(op && n == 4 && !memcmp(op, "read", n), "第一项仍是 read");
        op = xbus_frame_payload_iter(&registration.view, XB_FIELD_OPS, &cursor, &n);
        check(op && n == 5 && !memcmp(op, "write", n), "第二项仍是 write");
    }
    xbus_message_free(&msg);
}

static void check_forwarded_body(void) {
    uint8_t input[256], output[256];
    xb_indexed_frame frame;
    xbus_message msg = {0};
    size_t len = build_frame(input, sizeof(input), XBUS_FRAME_REQUEST, 7,
                             "client", "echo", "read", "{}", 0, 0, -1);
    size_t written = 0;
    int ok = len && xb_frame_index(input, len, &frame) == XBUS_FRAME_OK &&
             xb_frame_unpack(&frame, &msg, NULL) == XBUS_OK && msg.body && !strcmp(msg.body, "{}");
    check(ok, "转发前完成结构和正文校验");
    if (ok) {
        const xb_field_view *body = &frame.fields[XB_FIELD_BODY - XB_FIELD_SRC];
        check(xb_frame_encode_routed(&msg, XBUS_FRAME_VERSION, 0, output, sizeof(output), &written,
                                     body) == XBUS_OK && written == len && !memcmp(input, output, len),
              "原样转发不改变报文字节");
        memcpy(msg.body, "xx", 2);
        check(xb_frame_encode_routed(&msg, XBUS_FRAME_VERSION, 0, output, sizeof(output), &written,
                                     body) == XBUS_ERR_INVALID_ARG, "等长改写也必须重新校验 JSON");
        msg.body[1] = 0;
        check(xb_frame_encode_routed(&msg, XBUS_FRAME_VERSION, 0, output, sizeof(output), &written,
                                     body) == XBUS_ERR_INVALID_ARG, "缩短正文不能复用旧校验");
        memcpy(msg.body, "[]", 3);
        xbus_message decoded = {0};
        check(xb_frame_encode_routed(&msg, XBUS_FRAME_VERSION, 0, output, sizeof(output), &written,
                                     body) == XBUS_OK &&
                  xb_frame_decode_message(output, written, &decoded, NULL) == XBUS_OK &&
                  decoded.body && !strcmp(decoded.body, "[]"), "合法改写按新正文编码");
        xbus_message_free(&decoded);
    }
    xbus_message_free(&msg);
}

int main(void) {
    uint8_t frame[XBUS_MAX_MESSAGE];
    size_t len;
    printf("[frame-msg-test] ===== xbus_message <-> 二进制帧 自检 =====\n");

    /* 常见 JSON、回退路径和截断输入的判定应与原解析器相同。 */
    const char *cases[] = {
        "true", "false", "null", "-0.3e+12", " [1, 2, -4E-3] ", "{\"a\":[true,null,{}]}",
        "\"中文\"", "\"a\\n\\t\\\"b\"", "\"\\uD83D\\uDE00\"", "\"\\uDC00\"",
        "[1,]", "{", "{\"k\":}", "[1e]", "1xyz", "\"\\", "[] []", "  ", "[[",
        "[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[0]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]"
    };
    for (size_t i = 0; i < sizeof(cases) / sizeof(cases[0]); ++i) {
        cJSON *item = xb_json_parse(cases[i]);
        check(xb_body_is_json(cases[i]) == (item != NULL), cases[i]);
        cJSON_Delete(item);
    }
    check_indexed_fields();
    check_forwarded_body();

    {
        char bytes[] = {0, (char)0xff, 'a', 0};
        xbus_message m = {.kind = XBUS_STREAM_DATA, .req_id = 42, .body = bytes,
                          .chunk_len = sizeof(bytes), .stream_value = 7};
        xbus_message decoded = {0};
        check(xb_frame_encode_message(&m, frame, sizeof(frame), &len) == XBUS_OK &&
              xb_frame_decode_message(frame, len, &decoded, NULL) == XBUS_OK &&
              decoded.kind == XBUS_STREAM_DATA && decoded.stream_value == 7 &&
              decoded.chunk_len == sizeof(bytes) && !memcmp(decoded.body, bytes, sizeof(bytes)),
              "DATA 按长度传递二进制和序号");
        /* 内部接收只借用正文，调用方读出的消息仍独立持有字节。 */
        static xb_reactor owner;
        xb_indexed_frame indexed;
        xbus_message endpoint = {0}, broker;
        const uint8_t *chunk = NULL;
        int indexed_ok = xb_frame_index(frame, len, &indexed) == XBUS_FRAME_OK;
        check(indexed_ok && xb_frame_unpack_stream(&indexed, &endpoint, NULL, &chunk) == XBUS_OK &&
              chunk && chunk == indexed.fields[XB_FIELD_BODY - XB_FIELD_SRC].data &&
              !endpoint.body && endpoint.chunk_len == sizeof(bytes), "端点借用 DATA 正文");
        check(indexed_ok && xb_frame_unpack_borrowed(&indexed, &broker, NULL, &owner) == XBUS_OK &&
              chunk && (const uint8_t *)broker.body == chunk, "Broker 直接引用 DATA 原帧");
        xbus_message_free(&endpoint);
        memset(frame, 0, sizeof(frame));
        check(decoded.body && !memcmp(decoded.body, bytes, sizeof(bytes)), "原帧复用不影响普通解码结果");

        m.timeout_ms = 1;
        check(xb_frame_encode_message(&m, frame, sizeof(frame), &len) == XBUS_OK &&
              xb_frame_index(frame, len, &indexed) == XBUS_FRAME_OK &&
              xb_frame_unpack_stream(&indexed, &endpoint, NULL, &chunk) == XBUS_ERR_PROTOCOL &&
              !chunk && !endpoint.body &&
              xb_frame_unpack_borrowed(&indexed, &broker, NULL, &owner) == XBUS_ERR_PROTOCOL &&
              !broker.body, "非法 DATA 不向内部消费者暴露正文");
        m.timeout_ms = 0;
        xbus_message_free(&endpoint);
        xbus_message_free(&decoded);
        m.chunk_len = XBUS_STREAM_CHUNK + 1;
        check(xb_frame_encode_message(&m, frame, sizeof(frame), &len) == XBUS_ERR_INVALID_ARG,
              "DATA 超出分块上限");
        m = (xbus_message){.kind = XBUS_STREAM_WINDOW, .req_id = 42};
        check(xb_frame_encode_message(&m, frame, sizeof(frame), &len) == XBUS_OK &&
              xb_frame_decode_message(frame, len, &decoded, NULL) == XBUS_ERR_PROTOCOL,
              "WINDOW 零增量被拒绝");
        m.kind = XBUS_STREAM_OPEN;
        m.stream_value = XBUS_ASSEMBLY_MAX + 1;
        check(xb_frame_encode_message(&m, frame, sizeof(frame), &len) == XBUS_OK &&
              xb_frame_decode_message(frame, len, &decoded, NULL) == XBUS_ERR_PROTOCOL,
              "OPEN 声明超出拼装上限被拒绝");
        xbus_message_free(&decoded);
    }

    /* ---- 1. 正常往返 ---- */
    {
        xbus_message m, out;
        size_t consumed = 0;
        xbus_message_init(&m);
        m.kind = XBUS_REQUEST;
        m.req_id = 42;
        m.src = (char *)"cli";
        m.dst = (char *)"echo";
        m.op = (char *)"read";
        m.body = (char *)"{\"k\":1}";
        m.operation_id = (char *)"operation-42";
        m.operation_source = (char *)"mqtt:device-1";
        len = 0;
        check(xb_frame_encode_message(&m, frame, sizeof(frame), &len) == XBUS_OK, "encode request");
        check(len > XBUS_FRAME_HEADER_SIZE, "帧长含 payload");

        xbus_message_init(&out);
        check(xb_frame_decode_message(frame, len, &out, &consumed) == XBUS_OK, "decode request");
        check(consumed == len, "consumed == 帧长");
        check(out.kind == XBUS_REQUEST, "kind 往返");
        check(out.req_id == 42, "req_id 往返");
        check(out.src && strcmp(out.src, "cli") == 0, "src 往返");
        check(out.dst && strcmp(out.dst, "echo") == 0, "dst 往返");
        check(out.op && strcmp(out.op, "read") == 0, "op 往返");
        check(out.body && strcmp(out.body, "{\"k\":1}") == 0, "body 往返");
        check(out.operation_id && strcmp(out.operation_id, "operation-42") == 0,
              "operation_id 往返");
        check(out.operation_source && strcmp(out.operation_source, "mqtt:device-1") == 0,
              "operation_source 往返");
        check(out.error_code == 0, "无 ERROR 字段 -> error_code 0");
        xbus_message_free(&out);
        m.src = m.dst = m.op = m.body = NULL; /* 字面量不归 message_free 管 */
        m.operation_id = m.operation_source = NULL;
        xbus_message_free(&m);
    }

    /* ---- 2. 错误码往返 (含负值) ---- */
    {
        xbus_message out;
        len = build_frame(frame, sizeof(frame), XBUS_FRAME_REPLY, 7, NULL, NULL, NULL, NULL, 1,
                          XBUS_ERR_NO_TARGET, -1);
        check(len > 0, "encode 错误回复");
        xbus_message_init(&out);
        check(xb_frame_decode_message(frame, len, &out, NULL) == XBUS_OK, "decode 错误回复");
        check(out.kind == XBUS_REPLY && out.req_id == 7, "reply kind/req_id");
        check(out.error_code == XBUS_ERR_NO_TARGET, "负错误码原样往返");
        xbus_message_free(&out);
    }
    {
        xbus_message out;
        len = build_frame(frame, sizeof(frame), XBUS_FRAME_REPLY, 8, NULL, NULL, NULL, NULL, 1,
                          XBUS_ERR_FATAL, -1);
        xbus_message_init(&out);
        check(xb_frame_decode_message(frame, len, &out, NULL) == XBUS_OK, "decode -101");
        check(out.error_code == XBUS_ERR_FATAL, "业务码 -101 原样往返");
        xbus_message_free(&out);
    }

    /* ---- 3. error_code 的 i64 -> int 截断必须被拒 ----
     * 曾经 (int)get_i64() 直接截断: 2^32 变成 0, 一条带 ERROR flag 的失败回复
     * 会被解释成成功, 调用方拿到 error_code==0 和空 body。 */
    {
        xbus_message out;
        len = build_frame(frame, sizeof(frame), XBUS_FRAME_REPLY, 9, NULL, NULL, NULL, NULL, 1,
                          (int64_t)1 << 32, -1);
        xbus_message_init(&out);
        check(xb_frame_decode_message(frame, len, &out, NULL) == XBUS_ERR_PROTOCOL,
              "error_code = 2^32 (截断成 0) 被拒");
        check(out.error_code == 0, "被拒后 error_code 未被污染成成功");
        xbus_message_free(&out);
    }
    {
        xbus_message out;
        len = build_frame(frame, sizeof(frame), XBUS_FRAME_REPLY, 10, NULL, NULL, NULL, NULL, 1,
                          (int64_t)0xFFFFFFFF00000001LL, -1);
        xbus_message_init(&out);
        check(xb_frame_decode_message(frame, len, &out, NULL) == XBUS_ERR_PROTOCOL,
              "error_code = 0xFFFFFFFF00000001 (截断成 1) 被拒");
        xbus_message_free(&out);
    }
    {
        xbus_message out;
        /* INT_MIN / INT_MAX 是合法边界, 必须放行 */
        len = build_frame(frame, sizeof(frame), XBUS_FRAME_REPLY, 11, NULL, NULL, NULL, NULL, 1,
                          (int64_t)0x7FFFFFFF, -1);
        xbus_message_init(&out);
        check(xb_frame_decode_message(frame, len, &out, NULL) == XBUS_OK, "INT_MAX 放行");
        check(out.error_code == 0x7FFFFFFF, "INT_MAX 值正确");
        xbus_message_free(&out);

        len = build_frame(frame, sizeof(frame), XBUS_FRAME_REPLY, 12, NULL, NULL, NULL, NULL, 1,
                          -2147483647LL - 1, -1); /* INT_MIN */
        xbus_message_init(&out);
        check(xb_frame_decode_message(frame, len, &out, NULL) == XBUS_OK, "INT_MIN 放行");
        check(out.error_code == (int)(-2147483647LL - 1), "INT_MIN 值正确");
        xbus_message_free(&out);

        /* 刚越界就要拒 */
        len = build_frame(frame, sizeof(frame), XBUS_FRAME_REPLY, 12, NULL, NULL, NULL, NULL, 1,
                          2147483648LL, -1); /* INT_MAX + 1 */
        xbus_message_init(&out);
        check(xb_frame_decode_message(frame, len, &out, NULL) == XBUS_ERR_PROTOCOL,
              "INT_MAX+1 被拒");
        xbus_message_free(&out);
    }
    {
        xbus_message out;
        /* ERROR 字段长度不是 8: frame 层不管业务字段宽度, 由 message 层拒 */
        uint8_t payload[64];
        size_t used = 0;
        size_t consumed = 0;
        xbus_frame_header h;
        uint8_t eb[4] = {0, 0, 0, 1};
        xbus_frame_tlv_append(payload, sizeof(payload), &used, XB_FIELD_ERROR, eb, sizeof(eb));
        memset(&h, 0, sizeof(h));
        h.message_type = XBUS_FRAME_REPLY;
        h.request_id = 13;
        h.flags = XBUS_FRAME_FLAG_ERROR;
        len = 0;
        check(xbus_frame_encode(&h, NULL, 0, payload, used, frame, sizeof(frame), &len) ==
                  XBUS_FRAME_OK,
              "ERROR 字段 4 字节: frame 层放行 (不解释业务字段宽度)");
        xbus_message_init(&out);
        check(xb_frame_decode_message(frame, len, &out, &consumed) == XBUS_ERR_PROTOCOL,
              "ERROR 字段长度 != 8 被 message 层拒");
        xbus_message_free(&out);
    }

    /* ---- 4. ERROR flag 与 ERROR 字段必须一致 ---- */
    {
        xbus_message out;
        /* 带 ERROR flag 但没有 ERROR 字段 -> error_code 会是 0 (成功) */
        len = build_frame(frame, sizeof(frame), XBUS_FRAME_REPLY, 14, NULL, NULL, NULL,
                          "{\"ok\":true}", 0, 0, XBUS_FRAME_FLAG_ERROR);
        check(len > 0, "encode: 只有 ERROR flag");
        xbus_message_init(&out);
        check(xb_frame_decode_message(frame, len, &out, NULL) == XBUS_ERR_PROTOCOL,
              "有 ERROR flag 但 error_code=0 被拒 (不能被当成成功回复)");
        xbus_message_free(&out);

        /* 反过来: 有 ERROR 字段但没打 flag */
        len = build_frame(frame, sizeof(frame), XBUS_FRAME_REPLY, 15, NULL, NULL, NULL, NULL, 1,
                          XBUS_ERR_TIMEOUT, 0);
        check(len > 0, "encode: 只有 ERROR 字段");
        xbus_message_init(&out);
        check(xb_frame_decode_message(frame, len, &out, NULL) == XBUS_ERR_PROTOCOL,
              "有 ERROR 字段但没打 flag 被拒");
        xbus_message_free(&out);
    }

    /* ---- 5. 名字类字段的长度/字符校验 ----
     * JSON/REST 入口 (set_target_body + validate_name) 按 XB_NAME_MAX 拒;
     * 二进制帧曾经不校验, 4KB 长的 dst 也能进来。各入口的规则必须一致。 */
    {
        static char big[4096];
        xbus_message out;
        memset(big, 'a', sizeof(big));
        big[sizeof(big) - 1] = '\0';

        len = build_frame(frame, sizeof(frame), XBUS_FRAME_REQUEST, 16, NULL, big, "read", NULL, 0,
                          0, -1);
        check(len > 0, "encode: 4095 字节 dst");
        xbus_message_init(&out);
        check(xb_frame_decode_message(frame, len, &out, NULL) == XBUS_ERR_PROTOCOL,
              "超长 dst 被拒");
        check(out.dst == NULL, "被拒后 dst 未落地");
        xbus_message_free(&out);

        len = build_frame(frame, sizeof(frame), XBUS_FRAME_REQUEST, 17, NULL, "echo", big, NULL, 0,
                          0, -1);
        xbus_message_init(&out);
        check(xb_frame_decode_message(frame, len, &out, NULL) == XBUS_ERR_PROTOCOL,
              "超长 op 被拒");
        xbus_message_free(&out);

        len = build_frame(frame, sizeof(frame), XBUS_FRAME_REQUEST, 18, big, "echo", "read", NULL,
                          0, 0, -1);
        xbus_message_init(&out);
        check(xb_frame_decode_message(frame, len, &out, NULL) == XBUS_ERR_PROTOCOL,
              "超长 src 被拒");
        xbus_message_free(&out);
    }
    {
        xbus_message out;
        /* 刚好 XB_NAME_MAX 字节要放行 */
        char exact[XB_NAME_MAX + 1];
        memset(exact, 'a', XB_NAME_MAX);
        exact[XB_NAME_MAX] = '\0';
        len = build_frame(frame, sizeof(frame), XBUS_FRAME_REQUEST, 19, NULL, exact, "read", NULL,
                          0, 0, -1);
        xbus_message_init(&out);
        check(xb_frame_decode_message(frame, len, &out, NULL) == XBUS_OK, "XB_NAME_MAX 长度放行");
        check(out.dst && strlen(out.dst) == XB_NAME_MAX, "长度正好 XB_NAME_MAX");
        xbus_message_free(&out);
    }
    {
        xbus_message out;
        len = build_frame(frame, sizeof(frame), XBUS_FRAME_REQUEST, 20, NULL, "ec.ho", "read",
                          NULL, 0, 0, -1);
        xbus_message_init(&out);
        check(xb_frame_decode_message(frame, len, &out, NULL) == XBUS_ERR_PROTOCOL,
              "dst 含 '.' 被拒 (与 validate_name 一致)");
        xbus_message_free(&out);

        /* op 允许带 '.', 与 validate_op 一致 */
        len = build_frame(frame, sizeof(frame), XBUS_FRAME_REQUEST, 21, NULL, "echo", "a.b", NULL,
                          0, 0, -1);
        xbus_message_init(&out);
        check(xb_frame_decode_message(frame, len, &out, NULL) == XBUS_OK, "op 含 '.' 放行");
        check(out.op && strcmp(out.op, "a.b") == 0, "op 内容正确");
        xbus_message_free(&out);
    }
    {
        xbus_message out;
        len = build_frame(frame, sizeof(frame), XBUS_FRAME_REQUEST, 22, NULL, "ec\x01ho", "read",
                          NULL, 0, 0, -1);
        xbus_message_init(&out);
        check(xb_frame_decode_message(frame, len, &out, NULL) == XBUS_ERR_PROTOCOL,
              "dst 含控制字符被拒");
        xbus_message_free(&out);
    }

    /* ---- 6. body 必须是合法 JSON ---- */
    {
        xbus_message out;
        len = build_frame(frame, sizeof(frame), XBUS_FRAME_REQUEST, 23, NULL, "echo", "read",
                          "not json", 0, 0, -1);
        check(len > 0, "encode: 非 JSON body");
        xbus_message_init(&out);
        check(xb_frame_decode_message(frame, len, &out, NULL) == XBUS_ERR_PROTOCOL,
              "非 JSON body 被拒");
        check(out.body == NULL, "被拒后 body 未残留");
        xbus_message_free(&out);
    }

    /* ---- 7. 字段缺失是允许的 (可选语义) ---- */
    {
        xbus_message out;
        len = build_frame(frame, sizeof(frame), XBUS_FRAME_NOTIFY, 0, NULL, NULL, NULL, NULL, 0, 0,
                          -1);
        check(len == XBUS_FRAME_HEADER_SIZE, "空 payload notify");
        xbus_message_init(&out);
        check(xb_frame_decode_message(frame, len, &out, NULL) == XBUS_OK, "空 payload decode");
        check(out.kind == XBUS_NOTIFY && out.src == NULL && out.dst == NULL && out.op == NULL &&
                  out.body == NULL,
              "缺失字段全是 NULL");
        xbus_message_free(&out);
    }

    /* ---- 8. 复用消息不泄漏 / 不残留上一条内容 ---- */
    {
        xbus_message out;
        xbus_message_init(&out);
        len = build_frame(frame, sizeof(frame), XBUS_FRAME_REQUEST, 30, "cli", "echo", "read",
                          "{\"a\":1}", 0, 0, -1);
        check(xb_frame_decode_message(frame, len, &out, NULL) == XBUS_OK, "复用: 第一次 decode");
        check(out.src && strcmp(out.src, "cli") == 0, "复用: 第一次 src");
        /* 第二条没有 src: 不能残留上一条的 */
        len = build_frame(frame, sizeof(frame), XBUS_FRAME_REQUEST, 31, NULL, "echo", "read",
                          "{\"b\":2}", 0, 0, -1);
        check(xb_frame_decode_message(frame, len, &out, NULL) == XBUS_OK, "复用: 第二次 decode");
        check(out.src == NULL, "复用: 上一条的 src 已清掉");
        check(out.req_id == 31, "复用: req_id 已更新");
        check(out.body && strcmp(out.body, "{\"b\":2}") == 0, "复用: body 已更新");
        xbus_message_free(&out);
    }

    /* ---- 9. 编码入口与解码同规则: 非法消息在源头就失败 ----
     * 曾经 encode 不校验名字/body, 能编出 4KB dst, 对端 strict 解码才拒,
     * 报错方是无辜的。现在 encode 入口同规则拒。 */
    {
        static char big[4096];
        uint8_t buf[XBUS_MAX_MESSAGE];
        size_t ol = 0;
        xbus_message m;
        memset(big, 'a', sizeof(big));
        big[sizeof(big) - 1] = '\0';
        xbus_message_init(&m);
        m.kind = XBUS_REQUEST;
        m.dst = big;
        m.op = (char *)"read";
        check(xb_frame_encode_message(&m, buf, sizeof(buf), &ol) == XBUS_ERR_INVALID_ARG,
              "encode: 超长 dst 源头拒");
        m.dst = (char *)"ec.ho";
        check(xb_frame_encode_message(&m, buf, sizeof(buf), &ol) == XBUS_ERR_INVALID_ARG,
              "encode: dst 含 '.' 源头拒");
        m.dst = (char *)"echo";
        m.op = (char *)"a\x01b";
        check(xb_frame_encode_message(&m, buf, sizeof(buf), &ol) == XBUS_ERR_INVALID_ARG,
              "encode: op 控制字符源头拒");
        m.op = (char *)"read";
        m.body = (char *)"not json";
        check(xb_frame_encode_message(&m, buf, sizeof(buf), &ol) == XBUS_ERR_INVALID_ARG,
              "encode: 非 JSON body 源头拒");
        m.body = (char *)"{\"k\":1}";
        check(xb_frame_encode_message(&m, buf, sizeof(buf), &ol) == XBUS_OK,
              "encode: 合法消息放行 (对照)");
        m.operation_id = (char *)"";
        check(xb_frame_encode_message(&m, buf, sizeof(buf), &ol) == XBUS_ERR_INVALID_ARG,
              "encode: 空 operation_id 源头拒");
        m.operation_id = big;
        check(xb_frame_encode_message(&m, buf, sizeof(buf), &ol) == XBUS_ERR_INVALID_ARG,
              "encode: 超长 operation_id 源头拒");
        m.src = m.dst = m.op = m.body = NULL; /* 字面量不归 free 管 */
        m.operation_id = NULL;
        xbus_message_free(&m);
    }

    /* 本机截止时刻只能缩短相对预算，旧帧仍从解码时开始计时。 */
    {
        xbus_message req = {0}, out = {0};
        req.kind = XBUS_REQUEST;
        req.req_id = 39;
        req.timeout_ms = 2000;
        size_t legacy_len = 0;
        long long deadline = 0;
        const long long start = xb_now_ms();
        check(xb_frame_encode_message(&req, frame, sizeof(frame), &legacy_len) == XBUS_OK &&
              xb_frame_decode_local(frame, legacy_len, &out, NULL, &deadline) == XBUS_OK &&
              deadline >= start + 2000 && deadline <= xb_now_ms() + 2000, "旧帧使用相对预算");
        xbus_message_free(&out);
        check(xb_frame_encode_until(&req, XBUS_FRAME_VERSION, start, frame, sizeof(frame), &len) == XBUS_OK &&
              len == legacy_len + 12 &&
              xb_frame_decode_local(frame, len, &out, NULL, &deadline) == XBUS_OK &&
              deadline == start && !xb_refresh_budget(&out, deadline), "排队过期不能重置预算");
        xbus_message_free(&out);
        check(xb_frame_encode_until(&req, XBUS_FRAME_VERSION, start + 60000, frame, sizeof(frame), &len) == XBUS_OK &&
              xb_frame_decode_local(frame, len, &out, NULL, &deadline) == XBUS_OK &&
              deadline <= xb_now_ms() + 2000 && deadline >= start + 2000, "截止时刻不能扩大预算");
        xbus_message_free(&out);
        req.timeout_ms = XB_TIMEOUT_INFINITE;
        check(xb_frame_encode_until(&req, XBUS_FRAME_VERSION, start, frame, sizeof(frame), &len) ==
                  XBUS_ERR_INVALID_ARG, "无限等待与截止时刻互斥");
    }

    /* ---- 10. 重复单值 TLV 拒收 (防跨实现 smuggling) ----
     * frame 层只查结构不解释业务, 重复 DST 能编出来; message 层严格拒。 */
    {
        uint8_t payload[256];
        size_t used = 0;
        xbus_frame_header h;
        xbus_message out;
        xbus_frame_tlv_append(payload, sizeof(payload), &used, XB_FIELD_DST, "echo", 4);
        xbus_frame_tlv_append(payload, sizeof(payload), &used, XB_FIELD_DST, "evil", 4);
        memset(&h, 0, sizeof(h));
        h.message_type = XBUS_FRAME_REQUEST;
        h.request_id = 40;
        len = 0;
        check(xbus_frame_encode(&h, NULL, 0, payload, used, frame, sizeof(frame), &len) ==
                  XBUS_FRAME_OK,
              "encode: 重复 DST (frame 层不解释业务)");
        xbus_message_init(&out);
        check(xb_frame_decode_message(frame, len, &out, NULL) == XBUS_ERR_PROTOCOL,
              "重复 DST 被 message 层拒");
        xbus_message_free(&out);

        /* 对照: 单个 DST 放行 */
        used = 0;
        xbus_frame_tlv_append(payload, sizeof(payload), &used, XB_FIELD_DST, "echo", 4);
        h.request_id = 41;
        len = 0;
        check(xbus_frame_encode(&h, NULL, 0, payload, used, frame, sizeof(frame), &len) ==
                  XBUS_FRAME_OK,
              "encode: 单 DST");
        xbus_message_init(&out);
        check(xb_frame_decode_message(frame, len, &out, NULL) == XBUS_OK, "单 DST 放行 (对照)");
        check(out.dst && strcmp(out.dst, "echo") == 0, "单 DST 内容正确");
        xbus_message_free(&out);
    }

    printf("[frame-msg-test] ===== ok=%d bad=%d =====\n", g_ok, g_bad);
    if (g_bad == 0) {
        printf("[frame-msg-test] ALL PASS\n");
        return 0;
    }
    printf("[frame-msg-test] FAILED\n");
    return 1;
}
