#include "../bus_internal.h"
#include "../bus_trace_internal.h"
#include <stdlib.h>
#include <string.h>

_Static_assert(sizeof(xb_inflight) == XB_CACHE_LINE, "one transaction index per cache line");
_Static_assert(XB_CALLER_BUCKETS == 64, "one occupancy bit per caller bucket");
_Static_assert(XB_PENDING_CAP <= XB_BITMAP_CAPACITY, "ticket slot overflow");
_Static_assert(XBUS_BROKER_MAX_REACTORS <= XB_SLOT_OWNERS, "ticket owner overflow");

void xb_pending_init(xb_reactor *r, unsigned capacity) {
    xb_slots_init(&r->slots, capacity);
    r->wheel = (xb_timer_wheel){.tick = xb_now_ms() / XB_WHEEL_TICK_MS};
}

void xb_pending_arm(xb_reactor *r, xb_pending *p) {
    xb_wheel_arm(&r->wheel, r->pending, p);
}

/* 连接双向索引与时间轮、槽位在一次分片访问中更新。 */
static uint32_t *caller_head(xb_conn *c, unsigned shard, unsigned bucket) {
    return c->async_routes ? &c->async_routes[shard * XB_CALLER_BUCKETS + bucket]
                           : &c->inflight[shard].caller_head;
}

static inline xb_pending_link *links(xb_reactor *r, uint32_t id, int target) {
    xb_pending *p = &r->pending[id - 1];
    return target ? &p->to : &p->from;
}

static inline void attach(xb_reactor *r, uint32_t *head, uint32_t id, int target) {
    if (*head) links(r, *head, target)->prev = id;
    links(r, id, target)->next = *head;
    *head = id;
}

static inline void detach(xb_reactor *r, uint32_t *head, xb_pending_link link, int target) {
    if (link.prev) links(r, link.prev, target)->next = link.next;
    else *head = link.next;
    if (link.next) links(r, link.next, target)->prev = link.prev;
}

xb_pending *xb_pending_put(xb_reactor *r, xb_conn *caller, uint64_t caller_id,
                           xb_conn *target, uint32_t timeout_ms) {
    uint64_t key = xb_slots_take(&r->slots, r->index);
    if (!key) return NULL;
    xb_pending *p = &r->pending[xb_ticket_slot(key)];
    *p = (xb_pending){
        .used = 1, .caller = caller, .target = target, .caller_id = caller_id,
        .key = key,
        .expire_at = timeout_ms == XB_TIMEOUT_INFINITE ? INT64_MAX :
            xb_now_ms() + (timeout_ms ? (long long)timeout_ms : XB_PENDING_TTL_MS) + XB_PENDING_GRACE_MS
    };
    const uint32_t id = (uint32_t)xb_ticket_slot(key) + 1;
    if (caller) {
        unsigned bucket = caller_id & (XB_CALLER_BUCKETS - 1);
        uint32_t *head = caller_head(caller, r->index, bucket);
        if (caller->async_routes && !*head)
            caller->inflight[r->index].active_buckets |= UINT64_C(1) << bucket;
        attach(r, head, id, 0);
    }
    if (target) {
        xb_inflight *index = &target->inflight[r->index];
        attach(r, &index->target_head, id, 1);
        ++index->count;
    }
    xb_pending_arm(r, p);
    return p;
}

xb_pending *xb_pending_get(xb_reactor *r, uint64_t key) {
    unsigned slot = xb_ticket_slot(key);
    if (slot >= r->slots.capacity || xb_ticket_owner(key) != r->index) return NULL;
    xb_pending *p = &r->pending[slot];
    return p->used && p->key == key ? p : NULL;
}

void xb_pending_erase(xb_reactor *r, size_t slot) {
    if (slot >= r->slots.capacity || !r->pending[slot].used) return;
    xb_pending *p = &r->pending[slot];
    xb_wheel_remove(&r->wheel, r->pending, p);
    if (p->caller) {
        unsigned bucket = p->caller_id & (XB_CALLER_BUCKETS - 1);
        uint32_t *head = caller_head(p->caller, r->index, bucket);
        detach(r, head, p->from, 0);
        if (p->caller->async_routes && !*head)
            p->caller->inflight[r->index].active_buckets &= ~(UINT64_C(1) << bucket);
    }
    if (p->target) {
        xb_inflight *index = &p->target->inflight[r->index];
        detach(r, &index->target_head, p->to, 1);
        --index->count;
    }
    if (p->shared_slot) xb_hot_return(p);
    if (p->stream) xb_stream_unbind(p);
    *p = (xb_pending){0};
    xb_slots_release(&r->slots, (uint16_t)slot);
}

void xb_pending_del(xb_reactor *r, uint64_t key) {
    if (xb_pending_get(r, key)) xb_pending_erase(r, xb_ticket_slot(key));
}

void xb_pending_expire(xb_reactor *r, long long now) {
    unsigned id;
    while (xb_wheel_next(&r->wheel, now, &id)) {
        while (id) {
            xb_pending *p = &r->pending[id - 1];
            unsigned next = p->next;
            if (now >= p->expire_at) {
                if (p->stream) xb_stream_route_fail(p, NULL, XBUS_ERR_TIMEOUT);
                else XB_TRACE_END(r, p, XBUS_ERR_TIMEOUT);
                xb_pending_erase(r, id - 1);
            }
            id = next;
        }
    }
}

xb_pending *xb_transaction_enter_caller(xb_conn *c, uint64_t ticket, xb_reactor **owner) {
    xbus_broker *b = c->broker;
    unsigned bucket = ticket & (XB_CALLER_BUCKETS - 1);
    for (unsigned n = 0; n < b->reactor_count; ++n) {
        xb_reactor *r = &b->reactors[(c->owner->index + n) % b->reactor_count];
        xb_route_enter(r);
        uint32_t id = *caller_head(c, r->index, bucket);
        while (id) {
            xb_pending *p = &r->pending[id - 1];
            if (p->caller == c && p->caller_id == ticket) {
                *owner = r;
                return p;
            }
            id = p->from.next;
        }
        xb_route_leave(r);
    }
    return NULL;
}

void xb_transaction_cancel(xb_conn *c, uint64_t ticket) {
    xb_reactor *r;
    xb_pending *p = xb_transaction_enter_caller(c, ticket, &r);
    if (!p) return;
    if (p->stream) xb_stream_route_fail(p, c, XBUS_ERR_CANCELLED);
    else XB_TRACE_END(r, p, XBUS_ERR_CANCELLED);
    xb_pending_erase(r, xb_ticket_slot(p->key));
    xb_route_leave(r);
}

/* 每次摘除都会同时修复双方链头，因此自调用和同一桶的多个请求也只结束一次。 */
static void disconnect_chain(xb_reactor *r, xb_conn *c, const uint32_t *head) {
    while (*head) {
        unsigned slot = *head - 1;
        xb_pending *p = &r->pending[slot];
        if (p->stream) xb_stream_route_fail(p, c, XBUS_ERR_UNAVAILABLE);
        else if (p->target == c && p->caller && p->caller != c)
            xb_send_error(p->caller, p->caller_id, 1, XBUS_ERR_UNAVAILABLE);
        XB_TRACE_END(r, p, p->target == c ? XBUS_ERR_UNAVAILABLE : XBUS_ERR_CLOSED);
        xb_pending_erase(r, slot);
    }
}

void xb_transactions_disconnect(xb_reactor *r, xb_conn *c) {
    xb_inflight *index = &c->inflight[r->index];
    disconnect_chain(r, c, &index->target_head);
    if (!c->async_routes) {
        disconnect_chain(r, c, &index->caller_head);
        return;
    }
    while (index->active_buckets) {
        unsigned bucket = __builtin_ctzll(index->active_buckets);
        disconnect_chain(r, c, caller_head(c, r->index, bucket));
    }
}

void xb_transactions_shutdown(xbus_broker *b) {
    /* 全局停机不再发送终止帧，所有连接和共享映射由生命周期层统一释放。 */
    for (size_t i = 0; i < XB_PENDING_CAP; ++i) free(b->pending[i].stream);
    memset(b->pending, 0, sizeof(b->pending));
}
