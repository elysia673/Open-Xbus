#include "../bus_internal.h"
#include "../bus_trace_internal.h"
#include <string.h>

/* 进入分片之前仅判断路径，不能跨分片借用连接指针。 */
xb_route_kind xb_route_classify(const xb_conn *c, const xbus_message *m, int *error) {
    *error = XBUS_OK;
    if ((m->kind == XBUS_REPLY || m->kind >= XBUS_STREAM_OPEN) && c->shared &&
        (m->req_id & XB_RING_TAG) == XB_RING_TAG) return XB_ROUTE_RING;
    if (m->kind == XBUS_REPLY) return XB_ROUTE_REPLY;
    if (m->kind == XBUS_NOTIFY) return XB_ROUTE_NOTIFY;
    if (m->kind >= XBUS_STREAM_OPEN) {
        if (!(c->feat & c->peer_feat & XBUS_FEAT_STREAM)) {
            *error = XBUS_ERR_NOT_SUPPORTED;
            return XB_ROUTE_REJECT;
        }
        if (m->kind != XBUS_STREAM_OPEN || c->mid) return XB_ROUTE_STREAM;
        if (m->error_code || (m->dst && !strcmp(m->dst, "bus"))) {
            *error = XBUS_ERR_NOT_SUPPORTED;
            return XB_ROUTE_REJECT;
        }
    }
    if (m->dst && !strcmp(m->dst, "bus")) return XB_ROUTE_SYSTEM;
    if (m->kind == XBUS_REQUEST && !m->method_id && m->op && !strcmp(m->op, "state"))
        return XB_ROUTE_STATE;
    return XB_ROUTE_REQUEST;
}

static xbus_code admit_rate(xb_reactor *r, xb_conn *caller, const xb_conn *target) {
    unsigned rate = target->policy.caller_rate;
    if (!rate || xb_rate_take(&caller->rates[(target->mid - 1u) % XB_MODULES_MAX], target->mid,
                              rate, target->policy.caller_burst, xb_now_ms())) return XBUS_OK;
    ++r->stats.rate_rejected;
    return XBUS_ERR_UNAVAILABLE;
}

void xb_route_message(xbus_broker *b, xb_conn *c, const xbus_message *input,
                      long long deadline, const xb_field_view *body, uint32_t schema) {
    xbus_message msg = *input;
    int error;
    xb_route_kind path = xb_route_classify(c, &msg, &error);
    xb_conn *target = NULL;
    uint32_t method;
    switch (path) {
    case XB_ROUTE_RING:
        xb_ring_reply(c, &msg, schema);
        return;
    case XB_ROUTE_REJECT:
        xb_send_error(c, msg.req_id, 1, error);
        return;
    case XB_ROUTE_STREAM:
        xb_flow_route(b, c, &msg);
        return;
    case XB_ROUTE_REPLY:
        xb_route_reply(b, c, msg, body, schema);
        return;
    case XB_ROUTE_NOTIFY: {
        atomic_fetch_add_explicit(&xb_local_stats(b)->notifies, 1, memory_order_relaxed);
        xb_reactor *r = c->owner;
        xb_route_enter(r);
        xbus_code rc = xb_route_resolve(&b->modules, &msg, 0, &target, &method);
        if (rc != XBUS_OK)
            atomic_fetch_add_explicit(&xb_local_stats(b)->drops, 1, memory_order_relaxed);
        else if ((rc = admit_rate(r, c, target)) != XBUS_OK ||
                 (rc = xb_forward_to(c, target, &msg, 0, body)) != XBUS_OK)
            atomic_fetch_add_explicit(&xb_local_stats(b)->notify_drops, 1, memory_order_relaxed);
        XB_TRACE_NOTIFY(r, c, target, &msg, method, body->len, rc);
        xb_route_leave(r);
        return;
    }
    default:
        break;
    }
    const int opening = msg.kind == XBUS_STREAM_OPEN;
    atomic_fetch_add_explicit(&xb_local_stats(b)->requests, 1, memory_order_relaxed);
    if (!xb_refresh_budget(&msg, deadline)) {
        xb_send_error(c, msg.req_id, 1, XBUS_ERR_TIMEOUT);
        XB_TRACE_EXPIRED(c, &msg, body->len);
        return;
    }
    if (path == XB_ROUTE_SYSTEM) {
        xb_observe_bus(b, c, &msg);
        return;
    }
    const int state_query = path == XB_ROUTE_STATE;
    const uint64_t caller_id = msg.req_id;
    /* 优先使用调用方所在分片，满时换到下一个。进入选定分片后再解析目标。
     * 取件号直接编码分片、槽位与代际。 */
    xbus_code rc = XBUS_ERR_UNAVAILABLE;
    unsigned index = c->owner->index;
    for (unsigned n = 0; n < b->reactor_count; ++n) {
        xb_reactor *r = &b->reactors[index];
        xb_route_enter(r);
        msg.op = input->op; /* 上一分片借出的 op 已失效 */
        rc = xb_route_resolve(&b->modules, &msg, state_query, &target, &method);
        if (!n && rc == XBUS_OK && !state_query && target->policy.reactor_plus_one &&
            target->policy.reactor_plus_one != index + 1) {
            index = target->policy.reactor_plus_one - 1;
            xb_route_leave(r);
            /* 不跨区借用目标。切换只允许一次，重新校验地址和方法。 */
            r = &b->reactors[index];
            xb_route_enter(r);
            msg.op = input->op;
            rc = xb_route_resolve(&b->modules, &msg, state_query, &target, &method);
        }
        const int local_state = rc == XBUS_OK && state_query && !target->forward_only;
        if (rc == XBUS_OK && !local_state && r->slots.live == r->slots.capacity &&
            n + 1 < b->reactor_count) {
            xb_route_leave(r);
            index = (index + 1) % b->reactor_count;
            continue;
        }
        if (rc == XBUS_OK && !local_state) rc = admit_rate(r, c, target);
        if (local_state) {
            XB_TRACE_STATE_REQUEST(r, c, target, &msg, body->len);
            rc = xb_observe_state(r, c, target, caller_id);
            if (rc == XBUS_OK)
                atomic_fetch_add_explicit(&xb_local_stats(b)->replies, 1, memory_order_relaxed);
        } else if (rc == XBUS_OK) {
            xb_pending *pending = xb_pending_put(r, c, caller_id, target, msg.timeout_ms);
            if (!pending) {
                rc = XBUS_ERR_UNAVAILABLE;
            } else {
                msg.req_id = pending->key;
                if (opening) {
                    rc = xb_flow_bind(pending, &msg, 0);
                    if (rc == XBUS_OK) xb_pending_arm(r, pending);
                }
                if (rc == XBUS_OK) {
                    rc = xb_deliver_request(pending, &msg, body, deadline, opening ? 0 : schema, method);
                    if (rc != XBUS_OK)
                        atomic_fetch_add_explicit(&xb_local_stats(b)->drops, 1, memory_order_relaxed);
                }
                if (rc != XBUS_OK) xb_pending_del(r, msg.req_id);
            }
        }
        if (rc == XBUS_ERR_UNAVAILABLE) ++r->stats.rejected;
        XB_TRACE_REQUEST(r, c, target, &msg, caller_id, method, body->len, rc, local_state);
        xb_route_leave(r);
        break;
    }
    if (rc != XBUS_OK) xb_send_error(c, caller_id, 1, rc);
}
