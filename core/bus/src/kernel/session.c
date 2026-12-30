#include "../bus_internal.h"
#include <xiya/json/writer.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

/* ---------------- 握手 (一行 JSON; 之后全部是二进制帧) ---------------- */

static xbus_code send_handshake_ack(xb_conn *c, int ok, int code, int ver, uint32_t mid) {
    xjson_writer *w = xjson_writer_create(1024);
    if (w == NULL) {
        xb_conn_abort(c);
        return XBUS_ERR_INTERNAL;
    }

    xjson_code xc = xjson_object_begin(w);
    if (xc == XJSON_OK) xc = xjson_key_int64(w, "xbus", ver);
    if (xc == XJSON_OK) xc = xjson_key_bool(w, "ok", ok != 0);
    if (xc == XJSON_OK && ok && mid != 0)
        xc = xjson_key_int64(w, "mid", (int64_t)mid);
    if (xc == XJSON_OK && ok)
        xc = xjson_key_int64(w, "feat", (int64_t)c->feat);
    if (xc == XJSON_OK && ok && c->shared_peer)
        xc = xjson_key_bool(w, "shm_v5", 1);
    if (xc == XJSON_OK && ok && c->shared_peer && c->broker->route_domain[0])
        xc = xjson_key_string(w, "route_domain", c->broker->route_domain);
    if (xc == XJSON_OK && ok && c->async_routes)
        xc = xjson_key_bool(w, "rpc_cancel", 1);
    if (xc == XJSON_OK && ok && c->reader->accept_fd)
        xc = xjson_key_bool(w, "shm_return", 1);
    if (xc == XJSON_OK && !ok)
        xc = xjson_key_int64(w, "code", code);
    if (xc == XJSON_OK) xc = xjson_object_end(w);

    char *line = NULL;
    if (xc == XJSON_OK) xc = xjson_writer_finish(w, &line);
    else xjson_writer_destroy(w);

    if (xc != XJSON_OK) {
        xb_conn_abort(c);
        return xc == XJSON_ERR_LIMIT ? XBUS_ERR_TOO_LARGE : XBUS_ERR_INTERNAL;
    }
    const xbus_code rc = xb_conn_send_control_line(c, line);
    free(line);
    if (rc != XBUS_OK) xb_conn_abort(c);
    return rc;
}

static void handle_handshake(xbus_broker *b, xb_conn *c, const cJSON *root) {
    const cJSON *ver = cJSON_GetObjectItemCaseSensitive(root, "xbus");
    const cJSON *role = cJSON_GetObjectItemCaseSensitive(root, "role");
    const cJSON *name_item = cJSON_GetObjectItemCaseSensitive(root, "name");
    const char *name = cJSON_IsString(name_item) ? name_item->valuestring : NULL;
    const char *r = cJSON_IsString(role) ? role->valuestring : NULL;
    const cJSON *ready_item = cJSON_GetObjectItemCaseSensitive(root, "ready");
    const cJSON *no_watch_item = cJSON_GetObjectItemCaseSensitive(root, "no_watch");
    const cJSON *auth_identity_item = cJSON_GetObjectItemCaseSensitive(root, "auth_identity");
    const char *auth_identity = cJSON_IsString(auth_identity_item)
                                    ? auth_identity_item->valuestring : NULL;
    const unsigned char *p;
    int negotiated;

    if (c->opened) { (void)send_handshake_ack(c, 0, XBUS_ERR_INVALID_STATE, XBUS_PROTOCOL_VERSION, 0); return; }
    /* 版本协商: 老对端只发 "xbus":N, 必须等于当前版本; 新对端可发 "ver":[min,max] 取交集。
     * 按 double 比, 不做 (unsigned)valuedouble 转换 (负数/超大值是 UB, 且该字段网络可达) */
    {
        const cJSON *range = cJSON_GetObjectItemCaseSensitive(root, "ver");
        int neg = XBUS_PROTOCOL_VERSION;
        if (range != NULL) {
            const cJSON *lo = cJSON_GetArrayItem(range, 0);
            const cJSON *hi = cJSON_GetArrayItem(range, 1);
            if (!cJSON_IsArray(range) || !cJSON_IsNumber(lo) || !cJSON_IsNumber(hi)) {
                (void)send_handshake_ack(c, 0, XBUS_ERR_INVALID_ARG, XBUS_PROTOCOL_VERSION, 0);
                return;
            }
            {
                /* 全程在 double 域比较, 界定到 [1,255] 后才转 int:
                 * (int)valuedouble 对超大/NaN 是 UB (float-cast-overflow) */
                double lo_d = lo->valuedouble;
                double hi_d = hi->valuedouble;
                double neg_d = hi_d < (double)XBUS_PROTOCOL_VERSION ? hi_d
                                                                    : (double)XBUS_PROTOCOL_VERSION;
                if (!(lo_d >= 1.0) || !(neg_d >= lo_d) || !(neg_d <= 255.0)) {
                    (void)send_handshake_ack(c, 0, XBUS_ERR_VERSION, XBUS_PROTOCOL_VERSION, 0);
                    return;
                }
                neg = (int)neg_d;
            }
        } else if (!cJSON_IsNumber(ver) || ver->valuedouble != (double)XBUS_PROTOCOL_VERSION) {
            (void)send_handshake_ack(c, 0, XBUS_ERR_VERSION, XBUS_PROTOCOL_VERSION, 0);
            return;
        }
        negotiated = neg;
    }
    if (!r || (strcmp(r, "module") != 0 && strcmp(r, "client") != 0)) {
        (void)send_handshake_ack(c, 0, XBUS_ERR_INVALID_ARG, XBUS_PROTOCOL_VERSION, 0);
        return;
    }
    uint32_t peer_feat_tmp = 0;
    {
        const cJSON *feat_item = cJSON_GetObjectItemCaseSensitive(root, "feat");
        double feat_d = cJSON_IsNumber(feat_item) ? feat_item->valuedouble : -1.0;
        if (!(feat_d >= 0.0) || !(feat_d <= 4294967295.0) ||
            feat_d != (double)(uint32_t)feat_d ||
            (((uint32_t)feat_d & XBUS_FEAT_CLOSED_VERBS) == 0)) {
            (void)send_handshake_ack(c, 0, XBUS_ERR_VERSION, XBUS_PROTOCOL_VERSION, 0);
            return;
        }
        peer_feat_tmp = (uint32_t)feat_d;
    }
    uint32_t verbs_tmp = 0; /* 先暂存, 全部校验通过后才提交: 被拒的握手不得在 conn 上留下 verbs/ops */
    {
        const cJSON *verbs = cJSON_GetObjectItemCaseSensitive(root, "verbs");
        if (verbs != NULL) {
            const cJSON *v;
            if (!cJSON_IsArray(verbs)) {
                (void)send_handshake_ack(c, 0, XBUS_ERR_INVALID_ARG, XBUS_PROTOCOL_VERSION, 0);
                return;
            }
            cJSON_ArrayForEach(v, verbs) {
                uint32_t bit = cJSON_IsString(v) ? xb_verb_bit(v->valuestring) : 0;
                if (bit == 0) {
                    (void)send_handshake_ack(c, 0, XBUS_ERR_INVALID_ARG, XBUS_PROTOCOL_VERSION, 0);
                    return;
                }
                verbs_tmp |= bit;
            }
        }
    }
    char ops_table[XB_OPS_MAX][XB_NAME_MAX + 1];
    int ops_n = -1; /* -1 = 本次握手无 ops 字段 (保持空表) */
    {
        const cJSON *ops = cJSON_GetObjectItemCaseSensitive(root, "ops");
        if (ops != NULL) {
            const char *names[XB_OPS_MAX];
            const cJSON *o;
            int n = 0;
            int i;
            if (!cJSON_IsArray(ops)) {
                (void)send_handshake_ack(c, 0, XBUS_ERR_INVALID_ARG, XBUS_PROTOCOL_VERSION, 0);
                return;
            }
            cJSON_ArrayForEach(o, ops) {
                if (!cJSON_IsString(o) || n >= XB_OPS_MAX) {
                    (void)send_handshake_ack(c, 0, XBUS_ERR_INVALID_ARG, XBUS_PROTOCOL_VERSION, 0);
                    return;
                }
                names[n++] = o->valuestring;
            }
            if (xb_module_contract_validate(verbs_tmp, names, n) != XBUS_OK) {
                (void)send_handshake_ack(c, 0, XBUS_ERR_INVALID_ARG, XBUS_PROTOCOL_VERSION, 0);
                return;
            }
            for (i = 0; i < n; ++i) memcpy(ops_table[i], names[i], strlen(names[i]) + 1);
            ops_n = n;
        }
    }
    const int as_module = strcmp(r, "module") == 0;
    const cJSON *version = cJSON_GetObjectItemCaseSensitive(root, "module_version");
    const cJSON *forward = cJSON_GetObjectItemCaseSensitive(root, "forward_only");
    if ((version && (!as_module || !cJSON_IsString(version) ||
                     xb_module_version_validate(version->valuestring) != XBUS_OK)) ||
        (forward && (!as_module || !cJSON_IsBool(forward) ||
                     (cJSON_IsTrue(forward) && !cJSON_IsTrue(no_watch_item))))) {
        (void)send_handshake_ack(c, 0, XBUS_ERR_INVALID_ARG, XBUS_PROTOCOL_VERSION, 0);
        return;
    }
    if (auth_identity_item != NULL) {
        size_t identity_len = auth_identity ? strlen(auth_identity) : 0;
        if (!as_module || !cJSON_IsString(auth_identity_item) || auth_identity == NULL ||
            identity_len == 0 || identity_len > XBUS_MQTT_IDENTITY_MAX ||
            !cJSON_IsTrue(no_watch_item) || name == NULL ||
            strlen(name) <= identity_len + 1u ||
            strncmp(name, auth_identity, identity_len) != 0 ||
            name[identity_len] != '/' || name[identity_len + 1u] == '\0' ||
            strchr(name + identity_len + 1u, '/') != NULL) {
            (void)send_handshake_ack(c, 0, XBUS_ERR_INVALID_ARG, XBUS_PROTOCOL_VERSION, 0);
            return;
        }
        for (p = (const unsigned char *)auth_identity; *p; ++p) {
            if (*p <= 0x20 || *p == 0x7f || *p == '.' || *p == '/' ||
                *p == '+' || *p == '#') {
                (void)send_handshake_ack(c, 0, XBUS_ERR_INVALID_ARG, XBUS_PROTOCOL_VERSION, 0);
                return;
            }
        }
    }
    char *contract_tmp = NULL;
    {
        const cJSON *contract = cJSON_GetObjectItemCaseSensitive(root, "contract");
        if (contract != NULL) {
            if (!as_module || !cJSON_IsString(contract) ||
                xb_contract_validate(contract->valuestring) != XBUS_OK) {
                (void)send_handshake_ack(c, 0, XBUS_ERR_INVALID_ARG, XBUS_PROTOCOL_VERSION, 0);
                return;
            }
            contract_tmp = strdup(contract->valuestring);
            if (contract_tmp == NULL) {
                (void)send_handshake_ack(c, 0, XBUS_ERR_INTERNAL, XBUS_PROTOCOL_VERSION, 0);
                return;
            }
        }
    }
    if (!xb_module_name_ok(name) || !strcmp(name, "bus")) {
        free(contract_tmp);
        (void)send_handshake_ack(c, 0, XBUS_ERR_INVALID_ARG, XBUS_PROTOCOL_VERSION, 0);
        return;
    }

    /* 先读取宿主的注册策略，握手期间修改的策略留给下一次注册。
     * 禁用共享通道时不创建映射，也不在全局暂停期间分配或销毁映射。 */
    xbus_module_policy policy = {0};
    if (as_module) {
        pthread_mutex_lock(&b->lock);
        policy = xb_module_policy_locked(b, name);
        pthread_mutex_unlock(&b->lock);
    }
    const int framed_only = policy.max_pending || policy.max_queue_bytes || policy.max_streams ||
                            policy.reactor_plus_one || policy.disable_stream || policy.max_pending_per_caller ||
                            policy.fair_quantum_bytes || policy.queue_high_bytes || policy.caller_rate;
    const cJSON *group = cJSON_GetObjectItemCaseSensitive(root, "shm_v5");
    int eligible = !framed_only && !policy.disable_shared_memory &&
        b->hot && c->transport == XB_TRANSPORT_UNIX && !auth_identity &&
        !cJSON_IsTrue(forward) && cJSON_IsString(group) && strlen(group->valuestring) == 32;
    int ro = -1;
    struct xb_shm *area = as_module && eligible && strcmp(group->valuestring, xb_shm_group())
        ? xb_shm_create(&ro) : NULL;
    registry_lock(b);
    /* client 不得冒用已注册模块名 (SRC 是 broker 背书身份, 冒用会让 handler 分不清真假)。
     * 注意: 名字索引只收录模块, client 之间仍可重名 (client 不进路由表, 重名不会误投)。 */
    xb_registration registration;
    xbus_code reason = xb_modules_prepare(&b->modules, name, as_module, &registration);
    if (reason != XBUS_OK) {
        registry_unlock(b);
        if (ro >= 0) close(ro);
        xb_shm_free(area);
        free(contract_tmp);
        (void)send_handshake_ack(c, 0, reason, XBUS_PROTOCOL_VERSION, 0);
        return;
    }
    if (!as_module && cJSON_IsTrue(cJSON_GetObjectItemCaseSensitive(root, "rpc_cancel")))
        c->async_routes = calloc(XB_CALLER_BUCKETS * b->reactor_count, sizeof(*c->async_routes));
    c->policy = policy;
    if (policy.disable_stream) c->feat &= ~XBUS_FEAT_STREAM;
    if (eligible) {
        memcpy(c->hot_group, group->valuestring, sizeof c->hot_group);
        c->shared_peer = 1;
        c->shared = area;
        c->shared_fd = ro;
        if (area) xb_ring_open(c);
        c->reader->accept_fd = area && cJSON_IsTrue(cJSON_GetObjectItemCaseSensitive(root, "shm_return"));
    }
    c->proto_ver = negotiated;
    c->mid = registration.mid;
    /* 校验全过才提交暂存的 verbs/ops: 被拒的握手行不在 conn 上留残留,
     * 否则下一次(合法)握手会继承被拒那次声明的能力 */
    c->verbs = verbs_tmp;
    c->peer_feat = peer_feat_tmp;
    /* 租约只对**双方都宣告心跳的模块连接**启用。客户端不进路由表, 空闲是常态;
     * 老模块不宣告该位, 保持原行为 —— 健康但长期空闲的旧模块不能被误删。 */
    if (as_module && (c->feat & c->peer_feat & XBUS_FEAT_HEARTBEAT) != 0) {
        c->heartbeat_interval_ms = XB_HEARTBEAT_INTERVAL_MS;
        c->lease_timeout_ms = XB_LEASE_TIMEOUT_MS;
        atomic_store_explicit(&c->last_seen_ms, xb_now_ms(), memory_order_relaxed);
    }
    if (ops_n >= 0) {
        memcpy(c->ops, ops_table, (size_t)ops_n * (XB_NAME_MAX + 1));
        c->op_count = ops_n;
    }
    snprintf(c->name, sizeof(c->name), "%s", name);
    c->opened = 1;
    c->ready = (ready_item != NULL && cJSON_IsFalse(ready_item)) ? 0 : 1;
    c->forward_only = cJSON_IsTrue(forward);
    if (version) snprintf(c->module_version, sizeof(c->module_version), "%s", version->valuestring);
    c->no_watch = (no_watch_item != NULL && cJSON_IsTrue(no_watch_item)) ? 1 : 0;
    if (auth_identity != NULL)
        snprintf(c->auth_identity, sizeof(c->auth_identity), "%s", auth_identity);
    c->framed = 1; /* ack 是行文本, 之后的连接内容是二进制帧 */
    if (!framed_only) xb_hot_bind(c, root);
    /* 先排入文本 ACK 再发布模块，保证后续二进制帧在 ACK 之后发送。 */
    if (send_handshake_ack(c, 1, 0, c->proto_ver, c->mid) != XBUS_OK) {
        xb_hot_unbind(c);
        /* ACK 未能入队，不发布模块。
         * mid 已消耗不回收 (OOM 极罕见, 有界浪费; 回收需 mid 分配器支持, 不值当)。 */
        c->opened = 0;
        c->framed = 0;
        free(contract_tmp);
        registry_unlock(b);
        return;
    }
    c->contract_json = contract_tmp;
    xb_registry_commit_locked(b, c, &registration);
    registry_unlock(b);
}

void xb_session_open(xbus_broker *b, xb_conn *c, const char *line) {
    cJSON *root = xb_json_parse(line);
    const cJSON *method;
    const cJSON *id_item;
    int has_id;
    uint64_t id = 0;

    if (!root) {
        xb_send_error(c, 0, 0, XBUS_ERR_PROTOCOL);
        return;
    }
    method = cJSON_GetObjectItemCaseSensitive(root, "method");
    id_item = cJSON_GetObjectItemCaseSensitive(root, "id");
    /* 数字 id 要先过范围检查: cJSON 用 double 承载, 负数/小数/超大值直接
     * (uint64_t)valuedouble 是 UB (UBSan: float-cast-overflow), 而这一行是网络可达的 */
    has_id = xb_json_id(id_item, &id);
    if (cJSON_IsString(method) && !c->opened) {
        cJSON_Delete(root);
        xb_send_error(c, id, has_id, XBUS_ERR_INVALID_STATE);
        return;
    }
    if (cJSON_IsNumber(cJSON_GetObjectItemCaseSensitive(root, "xbus")) &&
        !cJSON_IsString(method)) {
        handle_handshake(b, c, root);
        cJSON_Delete(root);
        return;
    }
    cJSON_Delete(root);
    /* 握手完成后连接已经是二进制帧; 这里只处理握手行 */
    if (has_id) xb_send_error(c, id, 1, XBUS_ERR_PROTOCOL);
    else xb_send_error(c, 0, 0, XBUS_ERR_PROTOCOL);
}


int xb_session_ping(xbus_broker *b, xb_conn *c, const xbus_message *msg, uint32_t control) {
    if (c->async_routes && control == XB_RPC_CANCEL) {
        xb_transaction_cancel(c, msg->req_id);
        return 0;
    }
    if (c->shared && control == XB_SHM_CONFIRM) {
        if (c->reader->accept_fd) {
            c->reader->accept_fd = 0;
            if (c->reader->received_plus_one) {
                if (!xb_shm_return_valid(c->reader->received_plus_one - 1)) return -1;
                c->return_plus_one = c->reader->received_plus_one;
                c->reader->received_plus_one = 0;
            }
        }
        registry_lock(b);
        xb_hot_activate(c);
        registry_unlock(b);
        return 0;
    }
    if (!c->heartbeat_interval_ms) {
        xb_send_error(c, msg->req_id, 1, XBUS_ERR_PROTOCOL);
        return 0;
    }
    xbus_message pong = {.kind = XBUS_PONG, .sequence = msg->sequence};
    if (xb_conn_send_control_message(c, &pong) != XBUS_OK) xb_conn_abort(c);
    return 0;
}

/* 调用方已通过 registry_lock 暂停全部 pending 分片。 */
static int has_inflight(const xb_conn *c) {
    for (unsigned i = 0; i < XBUS_BROKER_MAX_REACTORS; ++i)
        if (c->inflight[i].count) return 1;
    return 0;
}

int xb_session_expired_locked(const xb_conn *c, long long now) {
    return c->heartbeat_interval_ms > 0 && !has_inflight(c) && !xb_hot_inflight(c) &&
        now - atomic_load_explicit(&c->last_seen_ms, memory_order_relaxed) >= c->lease_timeout_ms;
}
