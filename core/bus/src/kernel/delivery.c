#include "../bus_internal.h"
#include "../bus_trace_internal.h"
#include <string.h>

static void address_message(xb_conn *from, xb_conn *to, xbus_message *msg) {
    /* 请求、通知和回复的来源均由 broker 背书。 */
    msg->src = from->name;
    msg->src_id = from->mid;
    msg->dst = to->name;
    msg->dst_id = to->mid;
}

xbus_code xb_forward_to(xb_conn *from, xb_conn *to, xbus_message *msg, long long deadline,
                            const xb_field_view *body) {
    address_message(from, to, msg);
    return xb_conn_forward(to, from->connection_id, msg, deadline, body);
}

static void finish_reply(xb_reactor *r, uint32_t mid, xbus_message *msg, const xb_field_view *body) {
    xb_pending *p = xb_pending_get(r, msg->req_id);
    xbus_code rc = XBUS_ERR_UNAVAILABLE;
    if (p && mid && p->target && p->target->mid == mid) {
        if (p->target->owner != r) ++r->stats.cross_replies;
        if (p->sampled_at_us && !p->stream) {
            uint64_t elapsed = xb_sample_us() - p->sampled_at_us;
            unsigned bucket = elapsed <= 1 ? 0 : 64u - __builtin_clzll(elapsed - 1);
            if (bucket < XB_LATENCY_BUCKETS) ++r->stats.latency[bucket];
        }
        msg->req_id = p->caller_id;
        if (p->stream) {
            xb_stream_route_fail(p, p->target, msg->error_code ? msg->error_code : XBUS_ERR_PROTOCOL);
            rc = XBUS_OK;
        } else if (p->caller) {
            rc = xb_forward_to(p->target, p->caller, msg, 0, body);
            XB_TRACE_REPLY(r, p, msg, body->len, rc);
        }
        xb_pending_del(r, p->key);
    }
    if (rc != XBUS_OK) atomic_fetch_add_explicit(&xb_local_stats(r->broker)->drops, 1, memory_order_relaxed);
}

void xb_drain_completions(xb_reactor *r) {
    unsigned sources = atomic_exchange_explicit(&r->result_sources, 0, memory_order_acquire);
    for (; sources; sources &= sources - 1) {
        xb_completion_ring *q = &r->results[__builtin_ctz(sources)];
        unsigned pos;
        unsigned end = xb_spsc_batch(&q->cursor, &pos);
        while (pos != end) {
            xb_completion *item = &q->items[pos++ % XB_COMPLETIONS];
            xbus_message reply = {.kind = XBUS_REPLY, .req_id = item->ticket,
                .error_code = item->code, .body = item->len ? item->bytes : NULL};
            xb_field_view body = {(const uint8_t *)reply.body, item->len};
            finish_reply(r, item->mid, &reply, &body);
        }
        xb_spsc_release(&q->cursor, pos);
    }
}

void xb_route_reply(xbus_broker *b, xb_conn *c, xbus_message msg,
                    const xb_field_view *body, uint32_t slot) {
    atomic_fetch_add_explicit(&xb_local_stats(b)->replies, 1, memory_order_relaxed);
    /* 配对、投递和删除必须与并发断开、过期互斥。失败也不重试有副作用的操作。 */
    if (xb_ticket_owner(msg.req_id) >= b->reactor_count) {
        atomic_fetch_add_explicit(&xb_local_stats(b)->drops, 1, memory_order_relaxed);
        return;
    }
    xb_reactor *r = &b->reactors[xb_ticket_owner(msg.req_id)];
    xb_reactor *src = c->owner;
    /* 跨区借槽会改变回复归属。切换目的地之前按原连接顺序排空前一批。 */
    if (src->previous_owner && src->previous_owner != r->index + 1) {
        xb_reactor *prev = &b->reactors[src->previous_owner - 1];
        src->previous_owner = 0;
        /* 通知位可能已取走，但只有投递结束后消费者才发布 tail。
         * 本线程是唯一生产者，已消费至 head 时无需暂停旧分片。 */
        xb_spsc *q = &prev->results[src->index].cursor;
        unsigned head = atomic_load_explicit(&q->head, memory_order_relaxed);
        if (atomic_load_explicit(&q->tail, memory_order_acquire) != head) {
            xb_route_enter(prev);
            xb_drain_completions(prev);
            xb_route_leave(prev);
        }
    }
    if (slot && c->return_plus_one) {
        /* 只读自己连接且与 pending 绑定的回包槽。晚到通知不碰新槽。 */
        xb_route_enter(r);
        if (src != r) xb_drain_completions(r);
        xb_pending *p = xb_pending_get(r, msg.req_id);
        if (p && p->target == c) {
            char copy[XB_SHM_BYTES + 1];
            size_t len = 0;
            xbus_code rc = p->shared_slot == slot && !body->len ?
                xb_shm_snapshot(c->return_plus_one - 1, slot, msg.req_id, copy, &len) :
                XBUS_ERR_PROTOCOL;
            if (rc == XBUS_OK) xb_hot_count_reply(c);
            else { msg.error_code = rc; len = 0; }
            msg.body = len ? copy : NULL;
            xb_field_view snapshot = {(const uint8_t *)msg.body, len};
            finish_reply(r, c->mid, &msg, &snapshot);
        } else atomic_fetch_add_explicit(&xb_local_stats(b)->drops, 1, memory_order_relaxed);
        xb_route_leave(r);
        return;
    }
    if (src != r && c->mid && !msg.op && !msg.operation_id && !msg.operation_source &&
        !msg.method_id && !msg.timeout_ms && body->len <= XB_INLINE_REPLY) {
        xb_completion_ring *q = &r->results[src->index];
        unsigned h;
        if (xb_spsc_reserve(&q->cursor, XB_COMPLETIONS, &h)) {
            xb_completion *item = &q->items[h % XB_COMPLETIONS];
            item->mid = c->mid;
            item->ticket = msg.req_id;
            item->code = msg.error_code;
            item->len = body->len;
            if (body->len) memcpy(item->bytes, msg.body, body->len);
            item->bytes[body->len] = 0;
            xb_spsc_publish(&q->cursor, h);
            if (!atomic_fetch_or_explicit(&r->result_sources, 1u << src->index, memory_order_release))
                src->wake_mask |= 1u << r->index;
            src->previous_owner = r->index + 1;
            return;
        }
    }
    /* 同核、队列饱和及扩展回复保持原有交付和背压语义。 */
    xb_route_enter(r);
    if (src != r) xb_drain_completions(r);
    finish_reply(r, c->mid, &msg, body);
    xb_route_leave(r);
    return;
}

xbus_code xb_deliver_request(xb_pending *p, xbus_message *msg, const xb_field_view *body,
                             long long deadline, uint32_t schema, uint32_t method) {
    xb_conn *from = p->caller, *to = p->target;
    /* 数字调用可以不携带模板提示。method 已由 xb_route_resolve 校验并解析。 */
    if (to->shared && msg->kind == XBUS_REQUEST && method &&
        (schema || msg->dst_id || msg->method_id)) {
        unsigned slot = xb_hot_share(p, method, schema, msg, body->len, deadline);
        if (slot) {
            p->shared_slot = slot;
            address_message(from, to, msg);
            return xb_conn_send_slot(to, msg, deadline, slot);
        }
    }
    return xb_forward_to(from, to, msg, deadline, body);
}

/* 流数据受窗口和数据预算限制，WINDOW / END 等控制帧走保留额度。 */
xbus_code xb_deliver_stream(xb_conn *from, xb_conn *to, xbus_message *msg) {
    msg->src = msg->dst = NULL;
    msg->src_id = msg->dst_id = 0;
    if (msg->kind == XBUS_STREAM_OPEN) return xb_forward_to(from, to, msg, 0, NULL);
    if (msg->kind == XBUS_STREAM_DATA) return xb_conn_send_message(to, msg);
    return xb_conn_send_control_message(to, msg);
}
