#include "../bus_internal.h"
#include "../bus_trace_internal.h"
#include <stdio.h>
#include <string.h>

/* 重建 op 表; -1 = 超限或非法名 */
static int ops_load_into(char table[XB_OPS_MAX][XB_NAME_MAX + 1], int *count,
                         const char *const *names, int n) {
    int i;
    if (table == NULL || count == NULL || n < 0 || n > XB_OPS_MAX) return -1;
    for (i = 0; i < n; ++i) {
        if (!xb_op_name_ok(names[i])) return -1;
        snprintf(table[i], XB_NAME_MAX + 1, "%s", names[i]);
    }
    *count = n;
    return 0;
}

/* 初次发布和声明更新必须排在 ACK 入队之后。调用方持注册锁并已暂停全部分片。 */
static void announce_locked(xbus_broker *b, xb_conn *c) {
    if (!c->no_watch) xb_watch_emit_locked(b, "register", c);
}

void xb_registry_commit_locked(xbus_broker *b, xb_conn *c, const xb_registration *registration) {
    XB_TRACE_BIND(b, c);
    if (registration->mid) {
        xb_modules_publish(&b->modules, registration, c);
        xb_hot_refresh(c, 1);
        announce_locked(b, c);
    }
}

void xb_registry_ready(xbus_broker *b, xb_conn *c) {
    registry_lock(b);
    xb_routes_ready(&b->modules.routes, c);
    xb_hot_refresh(c, 1);
    if (c->mid && !c->no_watch) xb_watch_emit_locked(b, "ready", c);
    registry_unlock(b);
}

/* 摘除后不能再被路由查到。注销事件由调用方在相关请求全部结束后发出。 */
int xb_registry_detach_locked(xbus_broker *b, xb_conn *c) {
    xb_hot_unbind(c);
    c->detached = 1;
    c->watching = 0;
    return xb_modules_remove(&b->modules, c);
}

void xb_registry_update(xbus_broker *b, xb_conn *c, const xbus_message *msg,
                            const xbus_frame_view *view) {
    uint8_t payload[32];
    uint8_t frame[160];
    uint8_t midbuf[8];
    uint8_t errbuf[8];
    size_t used = 0;
    size_t flen = 0;
    size_t cursor = 0;
    size_t vl = 0;
    const uint8_t *v;
    char names[XB_OPS_MAX][XB_NAME_MAX + 1];
    int n = 0;
    int i;
    int clear_ops = 0;
    uint32_t verbs = c->verbs;
    int err = 0;
    xbus_code ack_rc = XBUS_ERR_INTERNAL;
    xbus_frame_header h;

    if (!c->opened || c->mid == 0) err = XBUS_ERR_INVALID_STATE;
    v = xbus_frame_payload_find(view, XB_FIELD_VERBS, &vl);
    if (err == 0 && v != NULL) {
        uint64_t u = 0;
        if (vl != 8) {
            err = XBUS_ERR_PROTOCOL;
        } else {
            for (i = 0; i < 8; ++i) u = (u << 8) | v[i];
            if (u > 0xFFFFFFFFull || (u & ~(uint64_t)XBUS_VERB_ALL) != 0)
                err = XBUS_ERR_INVALID_ARG;
            else verbs = (uint32_t)u;
        }
    }
    while (err == 0 && (v = xbus_frame_payload_iter(view, XB_FIELD_OPS, &cursor, &vl)) != NULL) {
        if (vl == 0) {
            /* 单个空 OPS TLV = 显式清空 op 表 (不再做表外 op 封闭校验; 能力仍由 verbs 位图决定);
             * 与其它 OPS 混用则非法 */
            if (n != 0) {
                err = XBUS_ERR_INVALID_ARG;
                break;
            }
            clear_ops = 1;
            continue;
        }
        if (clear_ops) {
            /* 空 OPS 在前、非空 OPS 在后: 与反方向同罪, 拒。旧实现这里静默丢弃
             * 非空部分并回 OK ack, 调用方以为声明成功 */
            err = XBUS_ERR_INVALID_ARG;
            break;
        }
        if (n >= XB_OPS_MAX || vl > XB_NAME_MAX) {
            err = XBUS_ERR_INVALID_ARG;
            break;
        }
        memcpy(names[n], v, vl);
        names[n][vl] = '\0';
        ++n;
    }
    {
        /* 先在校验用的临时表里落地, 全通过才一次性提交 verbs+表:
         * 否则 verbs 已改而 ops 校验失败会留下半更新状态 */
        char tmp_table[XB_OPS_MAX][XB_NAME_MAX + 1];
        int tmp_count = -1; /* -1 = 本次不带 OPS, 保持原表 */
        if (err == 0 && n > 0) {
            const char *ptrs[XB_OPS_MAX];
            for (i = 0; i < n; ++i) ptrs[i] = names[i];
            if (xb_ops_validate(ptrs, n) != XBUS_OK) err = XBUS_ERR_INVALID_ARG;
            else {
                tmp_count = 0;
                if (ops_load_into(tmp_table, &tmp_count, ptrs, n) != 0) err = XBUS_ERR_INVALID_ARG;
            }
        }
        if (err == 0) {
            const char *ptrs[XB_OPS_MAX];
            int validate_n = clear_ops ? 0 : (tmp_count >= 0 ? tmp_count : c->op_count);
            if (!clear_ops && tmp_count < 0) {
                for (i = 0; i < validate_n; ++i) ptrs[i] = c->ops[i];
            } else if (!clear_ops) {
                for (i = 0; i < validate_n; ++i) ptrs[i] = tmp_table[i];
            }
            if (xb_module_contract_validate(verbs, ptrs, validate_n) != XBUS_OK)
                err = XBUS_ERR_INVALID_ARG;
        }
        /* ACK 入队与能力变更共用注册临界区，分片路由不能插队。
         * 控制队列满时断开连接，不能向其他请求发布尚未确认的新能力。 */
        memset(&h, 0, sizeof(h));
        h.message_type = XBUS_FRAME_REGISTER_ACK;
        h.request_id = msg->req_id;
        h.target_id = c->mid;
        h.flags = err != 0 ? XBUS_FRAME_FLAG_ERROR : 0;
        for (i = 0; i < 8; ++i) midbuf[i] = (uint8_t)((uint64_t)c->mid >> (56 - 8 * i));
        xbus_frame_tlv_append(payload, sizeof(payload), &used, XB_FIELD_MID, midbuf, 8);
        if (err != 0) {
            for (i = 0; i < 8; ++i) errbuf[i] = (uint8_t)((uint64_t)(int64_t)err >> (56 - 8 * i));
            xbus_frame_tlv_append(payload, sizeof(payload), &used, XB_FIELD_ERROR, errbuf, 8);
        }
        registry_lock(b);
        /* 先撤销直投，再拿出站锁。ACK 入队失败会断开，不可重新发布。 */
        if (!err) xb_hot_refresh(c, 0);
        pthread_mutex_lock(&c->qlock);
        h.sequence = ++c->seq_out;
        {
            int frc = xbus_frame_encode_version(&h, (uint16_t)c->proto_ver, NULL, 0, payload, used,
                                               frame, sizeof(frame), &flen);
            if (frc == XBUS_FRAME_OK)
                ack_rc = xb_conn_enqueue_control_locked(c, frame, flen);
            else
                ack_rc = frc == XBUS_FRAME_ERR_SIZE ? XBUS_ERR_TOO_LARGE : XBUS_ERR_PROTOCOL;
        }
        if (ack_rc == XBUS_OK && err == 0) {
            c->verbs = verbs;
            if (clear_ops) {
                c->op_count = 0; /* 显式清表: 不做 op 表封闭校验, 能力仍由 verbs 位图决定 */
            } else if (tmp_count >= 0) {
                memcpy(c->ops, tmp_table, (size_t)tmp_count * (XB_NAME_MAX + 1)); /* 只拷有效行 */
                c->op_count = tmp_count;
            }
        }
        pthread_mutex_unlock(&c->qlock);
        if (ack_rc == XBUS_OK && err == 0) {
            xb_hot_refresh(c, 1);
            XB_TRACE_BIND(b, c);
            announce_locked(b, c);
        }
        if (ack_rc != XBUS_OK) {
            atomic_fetch_add_explicit(&xb_local_stats(b)->drops, 1, memory_order_relaxed);
            xb_conn_abort(c);
        }
        registry_unlock(b);
    }
}
