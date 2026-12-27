// examples/bus/frame_test.c — 二进制帧 + TLV Payload 自检
#include <xiya/bus/frame.h>

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static int g_bad = 0;

static void check(int ok, const char *what) {
    if (ok) {
        printf("[frame-test] ok   %s\n", what);
    } else {
        printf("[frame-test] FAIL %s\n", what);
        ++g_bad;
    }
}

static void make_header(xbus_frame_header *h) {
    memset(h, 0, sizeof(*h));
    h->message_type = XBUS_FRAME_REQUEST;
    h->flags = 0;
    h->request_id = 0x1122334455667788ULL;
    h->source_id = 0x01020304u;
    h->target_id = 0x05060708u;
    h->interface_id = 0x0000000Au;
    h->method_id = 0x0000000Bu;
    h->sequence = 0x0000000Cu;
}

static size_t build_payload(uint8_t *buf, size_t cap) {
    size_t used = 0;
    uint8_t b = 1;
    uint8_t raw[4] = {0xDE, 0xAD, 0xBE, 0xEF};
    uint8_t i64[8] = {0, 0, 0, 0, 0, 0, 0, 42};
    xbus_frame_tlv_append(buf, cap, &used, XBUS_FIELD_STRING, "abc", 3);
    xbus_frame_tlv_append(buf, cap, &used, XBUS_FIELD_RAW, raw, 4);
    xbus_frame_tlv_append(buf, cap, &used, XBUS_FIELD_BOOL, &b, 1);
    xbus_frame_tlv_append(buf, cap, &used, XBUS_FIELD_I64, i64, 8);
    return used;
}

int main(void) {
    xbus_frame_header h;
    xbus_frame_view view;
    uint8_t buf[XBUS_FRAME_MAX_SIZE];
    size_t total = 0;
    size_t consumed = 0;
    size_t payload_len = 0;
    uint8_t payload[128];
    const uint8_t *v;
    size_t value_len = 0;

    check(xbus_frame_header_size() == 48, "header 48 字节");
    make_header(&h);
    payload_len = build_payload(payload, sizeof(payload));
    check(payload_len == 4 + 3 + 4 + 4 + 4 + 1 + 4 + 8, "payload TLV 总长");

    int rc = xbus_frame_encode(&h, NULL, 0, payload, payload_len, buf, sizeof(buf), &total);
    check(rc == XBUS_FRAME_OK, "encode TLV payload");
    check(total == 48 + payload_len, "total = 48 + payload");
    check(buf[0] == 'X' && buf[1] == 'B' && buf[2] == 'U' && buf[3] == 'S', "magic 大端");
    check(buf[4] == 0 && buf[5] == 1, "version=1 大端");
    check(buf[6] == 0 && buf[7] == 48, "header_len=48 大端");
    check(buf[8] == 0 && buf[9] == 0 && buf[10] == 0 && buf[11] == total, "total_len 大端");
    check(buf[12] == 0 && buf[13] == XBUS_FRAME_REQUEST, "message_type 大端");
    check(buf[48] == 0 && buf[49] == XBUS_FIELD_STRING && buf[50] == 0 && buf[51] == 3,
          "payload 首个 TLV = STRING len3");
    check(memcmp(buf + 52, "abc", 3) == 0, "TLV value 内容");

    {
        uint8_t vbuf[256];
        size_t vlen = 0;
        check(xbus_frame_encode_version(&h, 1, NULL, 0, payload, payload_len, vbuf,
                                        sizeof(vbuf), &vlen) == XBUS_FRAME_OK,
              "encode_version v1 ok");
        check(vbuf[4] == 0 && vbuf[5] == 1, "encode_version 写 v1");
        check(xbus_frame_encode_version(&h, 0, NULL, 0, payload, payload_len, vbuf,
                                        sizeof(vbuf), &vlen) == XBUS_FRAME_ERR_VERSION,
              "encode_version 拒绝 v0");
        check(xbus_frame_encode_version(&h, 2, NULL, 0, payload, payload_len, vbuf,
                                        sizeof(vbuf), &vlen) == XBUS_FRAME_ERR_VERSION,
              "encode_version 拒绝超过当前版本");
    }

    rc = xbus_frame_decode(buf, total, &view, &consumed);
    check(rc == XBUS_FRAME_OK, "decode TLV payload");
    check(consumed == total, "consumed = total");
    check(view.header.request_id == h.request_id, "request_id 往返");
    check(view.header.source_id == h.source_id && view.header.target_id == h.target_id,
          "source/target 往返");
    check(view.payload_len == payload_len, "payload_len 往返");

    v = xbus_frame_payload_find(&view, XBUS_FIELD_STRING, &value_len);
    check(v != NULL && value_len == 3 && memcmp(v, "abc", 3) == 0, "find STRING");
    v = xbus_frame_payload_find(&view, XBUS_FIELD_RAW, &value_len);
    check(v != NULL && value_len == 4 && memcmp(v, "\xDE\xAD\xBE\xEF", 4) == 0, "find RAW");
    v = xbus_frame_payload_find(&view, XBUS_FIELD_BOOL, &value_len);
    check(v != NULL && value_len == 1 && v[0] == 1, "find BOOL");
    v = xbus_frame_payload_find(&view, XBUS_FIELD_I64, &value_len);
    check(v != NULL && value_len == 8 && v[7] == 42, "find I64");
    check(xbus_frame_payload_find(&view, XBUS_FIELD_ERROR, &value_len) == NULL, "缺省字段 NULL");

    {
        uint8_t ext[64];
        size_t used = 0;
        const char *v1 = "abc";
        const uint32_t v2 = 0xDEADBEEF;
        xbus_frame_tlv_append(ext, sizeof(ext), &used, 1, v1, 3);
        xbus_frame_tlv_append(ext, sizeof(ext), &used, 2, &v2, sizeof(v2));
        rc = xbus_frame_encode(&h, ext, used, payload, payload_len, buf, sizeof(buf), &total);
        check(rc == XBUS_FRAME_OK, "encode 带 extension");
        check(xbus_frame_decode(buf, total, &view, &consumed) == XBUS_FRAME_OK, "decode 带 extension");
        check(view.header.header_len == 48 + used, "header_len 含 extension");
        check(view.payload_len == payload_len, "extension 不影响 payload");
        v = xbus_frame_find_ext(&view, 1, &value_len);
        check(v != NULL && value_len == 3 && memcmp(v, v1, 3) == 0, "find ext 1");
        v = xbus_frame_find_ext(&view, 2, &value_len);
        check(v != NULL && value_len == sizeof(v2) && memcmp(v, &v2, sizeof(v2)) == 0, "find ext 2");
    }

    {
        uint8_t *big = malloc(XBUS_FRAME_MAX_SIZE);
        uint8_t *big_out = malloc(XBUS_FRAME_MAX_SIZE);
        uint8_t *pl = malloc(65536);
        size_t big_value = XBUS_FRAME_MAX_SIZE - 48 - 4;
        size_t pu = 0;
        memset(big, 0x5A, big_value);
        check(xbus_frame_tlv_append(pl, 65536, &pu, XBUS_FIELD_RAW, big, big_value) == XBUS_FRAME_OK,
              "构造最大 TLV");
        rc = xbus_frame_encode(&h, NULL, 0, pl, pu, big_out, XBUS_FRAME_MAX_SIZE, &total);
        check(rc == XBUS_FRAME_OK && total == XBUS_FRAME_MAX_SIZE, "最大帧 65536");
        check(xbus_frame_decode(big_out, total, &view, &consumed) == XBUS_FRAME_OK &&
                  view.payload_len == pu,
              "最大帧 decode");
        free(pl);
        free(big);
        free(big_out);
    }

    make_header(&h);
    xbus_frame_encode(&h, NULL, 0, payload, payload_len, buf, sizeof(buf), &total);
    check(xbus_frame_decode(buf, total, &view, NULL) == XBUS_FRAME_OK, "坏帧基线");

    buf[0] = 0;
    check(xbus_frame_decode(buf, total, &view, NULL) == XBUS_FRAME_ERR_MAGIC, "bad magic");
    buf[0] = 'X';
    buf[4] = 2;
    check(xbus_frame_decode(buf, total, &view, NULL) == XBUS_FRAME_ERR_VERSION, "bad version");
    buf[4] = 0;
    buf[6] = 0;
    buf[7] = 47;
    check(xbus_frame_decode(buf, total, &view, NULL) == XBUS_FRAME_ERR_HEADER, "header_len < 48");
    buf[6] = 0;
    buf[7] = 48;
    buf[12] = 0;
    buf[13] = 0;
    check(xbus_frame_decode(buf, total, &view, NULL) == XBUS_FRAME_ERR_TYPE, "bad type");
    buf[12] = 0;
    buf[13] = XBUS_FRAME_REQUEST;
    buf[14] = 0x02;
    check(xbus_frame_decode(buf, total, &view, NULL) == XBUS_FRAME_ERR_FLAGS, "bad flags");
    buf[14] = 0;
    buf[44] = 1;
    check(xbus_frame_decode(buf, total, &view, NULL) == XBUS_FRAME_ERR_RESERVED, "reserved != 0");
    buf[44] = 0;
    {
        uint32_t bad_total = XBUS_FRAME_MAX_SIZE + 1;
        buf[8] = 0;
        buf[9] = 0;
        buf[10] = (uint8_t)(bad_total >> 8);
        buf[11] = (uint8_t)bad_total;
        check(xbus_frame_decode(buf, total, &view, NULL) == XBUS_FRAME_ERR_TOTAL, "total > 65536");
    }
    xbus_frame_encode(&h, NULL, 0, payload, payload_len, buf, sizeof(buf), &total);
    check(xbus_frame_decode(buf, total - 1, &view, NULL) == XBUS_FRAME_ERR_SIZE, "truncated");
    check(xbus_frame_decode(buf, total, &view, NULL) == XBUS_FRAME_OK, "恢复");

    {
        uint8_t bad[128];
        size_t used = 0;
        uint8_t b = 1;
        xbus_frame_tlv_append(bad, sizeof(bad), &used, XBUS_FIELD_BOOL, &b, 1);
        bad[2] = 0;
        bad[3] = 5;
        check(xbus_frame_encode(&h, NULL, 0, bad, used, buf, sizeof(buf), &total) ==
                  XBUS_FRAME_ERR_PAYLOAD,
              "BOOL 长度错误被拒");
        bad[2] = 0;
        bad[3] = 1;
        bad[0] = 0;
        bad[1] = 0;
        check(xbus_frame_encode(&h, NULL, 0, bad, used, buf, sizeof(buf), &total) ==
                  XBUS_FRAME_ERR_PAYLOAD,
              "payload type=0 被拒");
    }

    {
        uint8_t stream[256];
        memcpy(stream, buf, total);
        memset(stream + total, 0xEE, 10);
        check(xbus_frame_decode(stream, total + 10, &view, &consumed) == XBUS_FRAME_OK &&
                  consumed == total,
              "流式 consumed");
    }

    {
        uint8_t bad[64];
        xbus_frame_header bh;
        size_t n = 0;
        make_header(&bh);
        xbus_frame_encode(&bh, NULL, 0, NULL, 0, bad, sizeof(bad), &n);
        bad[6] = 0;
        bad[7] = 52;
        bad[8] = 0;
        bad[9] = 0;
        bad[10] = 0;
        bad[11] = 52;
        bad[48] = 0;
        bad[49] = 1;
        bad[50] = 0;
        bad[51] = 4;
        check(xbus_frame_decode(bad, 52, &view, NULL) == XBUS_FRAME_ERR_EXT, "坏 extension");
        bad[48] = 0;
        bad[49] = 0;
        check(xbus_frame_decode(bad, 52, &view, NULL) == XBUS_FRAME_ERR_EXT, "extension type=0");
    }

    {
        uint8_t ext[8];
        size_t used = 0;
        check(xbus_frame_tlv_append(ext, sizeof(ext), &used, 1, "abcd", 4) == XBUS_FRAME_OK,
              "tlv_append 刚好放下");
        check(xbus_frame_tlv_append(ext, sizeof(ext), &used, 2, "x", 1) == XBUS_FRAME_ERR_SIZE,
              "tlv_append 空间不足");
        used = 0;
        check(xbus_frame_tlv_append(ext, sizeof(ext), &used, 0, "x", 1) == XBUS_FRAME_ERR_EXT,
              "tlv type=0 拒绝");
    }

    {
        h.message_type = XBUS_FRAME_NOTIFY;
        rc = xbus_frame_encode(&h, NULL, 0, NULL, 0, buf, sizeof(buf), &total);
        check(rc == XBUS_FRAME_OK && total == 48, "空 payload notify");
        check(xbus_frame_decode(buf, total, &view, NULL) == XBUS_FRAME_OK &&
                  view.payload_len == 0,
              "空 payload decode");
        check(xbus_frame_payload_find(&view, XBUS_FIELD_STRING, &value_len) == NULL,
              "空 payload find NULL");
    }

    /* ---- REGISTER / REGISTER_ACK + 数值化寻址字段 + payload_iter ---- */
    {
        /* 0x0105=VERBS 0x0106=OPS(可重复) 0x0107=MID: 总线保留段, frame 层不解释语义 */
        const uint16_t F_VERBS = 0x0105;
        const uint16_t F_OPS = 0x0106;
        const uint16_t F_MID = 0x0107;
        uint8_t buf[512];
        uint8_t payload[256];
        size_t used = 0;
        size_t total = 0;
        size_t consumed = 0;
        size_t value_len = 0;
        size_t cursor = 0;
        const uint8_t *v;
        xbus_frame_header h;
        xbus_frame_view view;
        uint8_t verbs[8] = {0, 0, 0, 0, 0, 0, 0, 5};
        uint8_t mid[8] = {0, 0, 0, 9};
        int rc;

        memset(&h, 0, sizeof(h));
        h.message_type = XBUS_FRAME_REGISTER;
        h.request_id = 77;
        h.source_id = 9;
        h.sequence = 1234;
        xbus_frame_tlv_append(payload, sizeof(payload), &used, F_VERBS, verbs, 8);
        xbus_frame_tlv_append(payload, sizeof(payload), &used, F_OPS, "read", 4);
        xbus_frame_tlv_append(payload, sizeof(payload), &used, F_OPS, "write", 5);
        xbus_frame_tlv_append(payload, sizeof(payload), &used, F_OPS, "list", 4);
        rc = xbus_frame_encode(&h, NULL, 0, payload, used, buf, sizeof(buf), &total);
        check(rc == XBUS_FRAME_OK, "encode REGISTER");
        rc = xbus_frame_decode(buf, total, &view, &consumed);
        check(rc == XBUS_FRAME_OK && consumed == total, "decode REGISTER");
        check(view.header.message_type == XBUS_FRAME_REGISTER, "REGISTER 类型往返");
        check(view.header.source_id == 9 && view.header.sequence == 1234,
              "source_id/sequence 透传");
        v = xbus_frame_payload_find(&view, F_VERBS, &value_len);
        check(v != NULL && value_len == 8 && v[7] == 5, "REGISTER 带 VERBS");
        /* 重复 TLV 按声明顺序迭代: 顺序即 method_id */
        cursor = 0;
        v = xbus_frame_payload_iter(&view, F_OPS, &cursor, &value_len);
        check(v != NULL && value_len == 4 && memcmp(v, "read", 4) == 0, "iter OPS[0]");
        v = xbus_frame_payload_iter(&view, F_OPS, &cursor, &value_len);
        check(v != NULL && value_len == 5 && memcmp(v, "write", 5) == 0, "iter OPS[1]");
        v = xbus_frame_payload_iter(&view, F_OPS, &cursor, &value_len);
        check(v != NULL && value_len == 4 && memcmp(v, "list", 4) == 0, "iter OPS[2]");
        check(xbus_frame_payload_iter(&view, F_OPS, &cursor, &value_len) == NULL, "iter 结束 NULL");

        used = 0;
        memset(&h, 0, sizeof(h));
        h.message_type = XBUS_FRAME_REGISTER_ACK;
        h.request_id = 77;
        h.target_id = 9;
        xbus_frame_tlv_append(payload, sizeof(payload), &used, F_MID, mid, 8);
        rc = xbus_frame_encode(&h, NULL, 0, payload, used, buf, sizeof(buf), &total);
        check(rc == XBUS_FRAME_OK, "encode REGISTER_ACK");
        rc = xbus_frame_decode(buf, total, &view, &consumed);
        check(rc == XBUS_FRAME_OK && view.header.message_type == XBUS_FRAME_REGISTER_ACK &&
                  view.header.target_id == 9,
              "REGISTER_ACK 往返 + target_id");

        memset(&h, 0, sizeof(h));
        h.message_type = 15; /* 9 至 14 为流帧 */
        check(xbus_frame_encode(&h, NULL, 0, NULL, 0, buf, sizeof(buf), &total) ==
                  XBUS_FRAME_ERR_TYPE,
              "未知类型 15 被拒");
        memset(&h, 0, sizeof(h));
        h.message_type = XBUS_FRAME_REGISTER;
        check(xbus_frame_encode(&h, NULL, 0, NULL, 0, buf, sizeof(buf), &total) == XBUS_FRAME_OK &&
                  total == 48,
              "空 REGISTER 帧 48 字节");
        buf[12] = 0;
        buf[13] = 15; /* 手工改成未分配类型再解码 */
        check(xbus_frame_decode(buf, 48, &view, &consumed) == XBUS_FRAME_ERR_TYPE,
              "解码侧同样拒未知类型");
    }

    if (g_bad == 0) {
        printf("[frame-test] ALL PASS\n");
        return 0;
    }
    printf("[frame-test] FAILED bad=%d\n", g_bad);
    return 1;
}
