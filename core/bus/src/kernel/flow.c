#include "../bus_internal.h"
#include <stdlib.h>

/* 仅推进双向窗口和序号，不取锁、不访问连接、不执行 I/O。 */
xb_flow_action xb_flow_step(xb_stream_route *s, unsigned dir, const xbus_message *m) {
    if (dir > 1) return XB_FLOW_INVALID;
    if (m->kind == XBUS_STREAM_WINDOW) {
        unsigned sender = dir ^ 1u;
        if (s->ended & (1u << sender)) return XB_FLOW_IGNORE;
        if (!m->stream_value || m->stream_value > XBUS_STREAM_WINDOW_BYTES - s->credit[sender])
            return XB_FLOW_INVALID;
        s->credit[sender] += m->stream_value;
        return XB_FLOW_FORWARD;
    }
    if ((s->ended & (1u << dir)) || m->stream_value != s->next[dir]) return XB_FLOW_INVALID;
    if (m->kind == XBUS_STREAM_DATA) {
        if (!m->chunk_len || m->chunk_len > s->credit[dir]) return XB_FLOW_INVALID;
        if (s->automatic) {
            if (m->chunk_len > s->remaining) return XB_FLOW_INVALID;
            s->remaining -= m->chunk_len;
        }
        s->credit[dir] -= m->chunk_len;
        ++s->next[dir];
        return XB_FLOW_FORWARD;
    }
    if (m->kind != XBUS_STREAM_END || s->remaining) return XB_FLOW_INVALID;
    s->ended |= 1u << dir;
    if (s->ended != 3) return XB_FLOW_FORWARD;
    return s->automatic && !dir ? XB_FLOW_WAIT_REPLY : XB_FLOW_FINISH;
}

/* 终止帧不消耗数据窗口。控制队列也满时关闭该连接，防止对端永等。 */
static void stream_error(xb_conn *to, uint64_t id, int code) {
    xbus_message m = {.kind = XBUS_STREAM_ERROR, .req_id = id, .error_code = code};
    if (xb_conn_send_control_message(to, &m) != XBUS_OK) {
        atomic_fetch_add_explicit(&xb_local_stats(to->broker)->drops, 1, memory_order_relaxed);
        xb_conn_abort(to);
    }
}

void xb_stream_route_fail(const xb_pending *p, xb_conn *except, int code) {
    /* 同一条失败路由即使要通知两端，也只记一次错误。 */
    atomic_fetch_add_explicit(&xb_local_stats(p->caller->broker)->errors, 1, memory_order_relaxed);
    if (p->caller != except) stream_error(p->caller, p->caller_id, code);
    if (p->target != except) stream_error(p->target, p->key, code);
}

void xb_stream_unbind(xb_pending *p) {
    p->expire_at = p->stream->expires;
    xb_quota_return(&p->target->streams_used, p->target->policy.max_streams);
    free(p->stream);
    p->stream = NULL;
    if (!p->caller->async_routes) atomic_store(&p->caller->stream_gid, 0);
}

static void stream_touch(xb_pending *p) {
    const xb_stream_route *s = p->stream;
    p->expire_at = xb_now_ms() + XB_STREAM_IDLE_MS;
    if (s->automatic && p->expire_at > s->expires) p->expire_at = s->expires;
}

xbus_code xb_flow_bind(xb_pending *p, const xbus_message *open, int reply) {
    if (!p || !p->caller || !p->target || p->caller->mid ||
        !(p->caller->feat & p->target->feat & p->caller->peer_feat & p->target->peer_feat & XBUS_FEAT_STREAM))
        return XBUS_ERR_NOT_SUPPORTED;
    if (p->stream) return XBUS_ERR_INVALID_STATE;
    unsigned limit = p->target->policy.max_streams;
    if (!xb_quota_take(&p->target->streams_used, limit)) return XBUS_ERR_UNAVAILABLE;
    xb_stream_route *stream = malloc(sizeof *stream);
    if (!stream) {
        xb_quota_return(&p->target->streams_used, limit);
        return XBUS_ERR_INTERNAL;
    }
    uint_fast64_t idle = 0;
    if (!p->caller->async_routes &&
        !atomic_compare_exchange_strong(&p->caller->stream_gid, &idle, p->key)) {
        xb_quota_return(&p->target->streams_used, limit);
        free(stream);
        return XBUS_ERR_INVALID_STATE;
    }
    p->stream = stream;
    *stream = (xb_stream_route){
        .expires = p->expire_at, .remaining = open->stream_value,
        .automatic = open->stream_value != 0,
        .ended = open->stream_value ? (reply ? 1u : 2u) : 0u
    };
    stream_touch(p);
    return XBUS_OK;
}

/* 调用方使用原请求号，模块使用 Broker 分配的 gid。 */
void xb_flow_route(xbus_broker *b, xb_conn *c, xbus_message *m) {
    unsigned dir = c->mid != 0;
    xb_reactor *r;
    xb_pending *p;
    if (!dir && c->async_routes) {
        p = xb_transaction_enter_caller(c, m->req_id, &r);
        if (!p) return;
    } else {
        uint64_t key = dir ? m->req_id : atomic_load(&c->stream_gid);
        if (!key || xb_ticket_owner(key) >= b->reactor_count) return;
        r = &b->reactors[xb_ticket_owner(key)];
        xb_route_enter(r);
        p = xb_pending_get(r, key);
    }
    uint64_t gid = dir ? m->req_id : (p ? p->key : 0);
    if (!p || (dir ? p->target != c : p->caller != c || p->caller_id != m->req_id)) {
        /* 迟到的 WINDOW/CANCEL 不能干扰下一条请求。 */
        if (dir && m->kind == XBUS_STREAM_OPEN) {
            atomic_fetch_add_explicit(&xb_local_stats(b)->errors, 1, memory_order_relaxed);
            stream_error(c, gid, XBUS_ERR_CLOSED);
        }
        xb_route_leave(r);
        return;
    }
    xb_conn *to = dir ? p->caller : p->target;
    xbus_code rc = XBUS_ERR_PROTOCOL;
    if (m->kind == XBUS_STREAM_OPEN) {
        /* 普通请求允许在收到大回复时才升级。 */
        if (p->stream || !dir || !m->stream_value) goto fail;
        rc = xb_flow_bind(p, m, 1);
        if (rc != XBUS_OK) {
            xb_send_error(to, p->caller_id, 1, rc);
            stream_error(c, gid, rc);
            goto erase;
        }
    } else if (!p->stream) {
        goto done;
    } else if (m->kind == XBUS_STREAM_CANCEL) {
        stream_error(to, dir ? p->caller_id : gid, XBUS_ERR_CLOSED);
        goto erase;
    } else if (m->kind == XBUS_STREAM_ERROR) {
        xb_stream_route_fail(p, c, m->error_code ? m->error_code : XBUS_ERR_CLOSED);
        goto erase;
    }
    xb_flow_action action = m->kind == XBUS_STREAM_OPEN ? XB_FLOW_FORWARD
                                                        : xb_flow_step(p->stream, dir, m);
    if (action == XB_FLOW_IGNORE) goto done;
    if (action == XB_FLOW_INVALID) goto fail;
    m->req_id = dir ? p->caller_id : gid;
    rc = xb_deliver_stream(c, to, m);
    if (rc != XBUS_OK) {
        atomic_fetch_add_explicit(&xb_local_stats(b)->drops, 1, memory_order_relaxed);
        goto fail;
    }
    if (action == XB_FLOW_WAIT_REPLY) {
        /* 自动请求拼装完成后，仍要保留配对直至 handler 最终回复。 */
        xb_stream_unbind(p);
        goto done;
    }
    if (action == XB_FLOW_FINISH) {
        atomic_fetch_add_explicit(&xb_local_stats(b)->replies, 1, memory_order_relaxed);
        goto erase;
    }
    stream_touch(p);
    goto done;
fail:
    xb_stream_route_fail(p, NULL, rc);
erase:
    xb_pending_del(r, gid);
    xb_route_leave(r);
    return;
done:
    xb_pending_arm(r, p);
    xb_route_leave(r);
}
