/* 每个分片同时只有一个生产者。每个订阅独立消费，槽内不保留连接、帧或业务指针。 */
#include "bus_trace_internal.h"

#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <sched.h>

typedef char trace_name[XB_NAME_MAX + 1];
typedef struct { trace_name caller, op; } trace_names;
_Static_assert(sizeof(trace_name) == sizeof(((xbus_trace_event *)0)->caller), "trace name capacity");
enum { SYMBOLS = 4096, CAP = XBUS_TRACE_CAPACITY, RINGS = XBUS_BROKER_MAX_REACTORS + 1 };

typedef struct {
    int64_t time_ms;
    uint64_t id, gid, order;
    uint32_t caller_mid, target_mid, method, target, size;
    int code;
    uint16_t caller, op, copied;
    uint8_t kind, generated;
} trace_record;

typedef struct {
    _Alignas(XB_CACHE_LINE) atomic_size_t head;
    atomic_uint_fast64_t dropped;
    _Alignas(XB_CACHE_LINE) atomic_size_t tail;
    _Alignas(XB_CACHE_LINE) trace_record records[CAP];
    /* 没有声明操作表或符号池耗尽时使用，不污染普通事件的缓存行。 */
    trace_names *names;
    char *bodies;
} trace_ring;

struct xbus_trace {
    xbus_broker *broker;
    xbus_trace *next;
    unsigned slot;
    size_t count, body_limit;
    trace_name *modules;
    /* 仅注册路径写入。已发布的字符串在订阅结束前不可修改或复用。 */
    unsigned used;
    uint16_t recent[256];
    trace_name symbols[SYMBOLS];
    atomic_bool local_writer;
    trace_ring rings[RINGS];
    _Alignas(XB_CACHE_LINE) atomic_uint_fast64_t published;
    _Alignas(XB_CACHE_LINE) uint64_t consumed;
};

static int compare_names(const void *a, const void *b) { return strcmp(a, b); }

/* 只在注册时及目标不存在时按名称查找。0 表示未订阅。 */
static uint32_t lookup(const xbus_trace *t, const char *name) {
    if (!name) return 0;
    const char (*entry)[XB_NAME_MAX + 1] = bsearch(name, t->modules, t->count,
                                                  sizeof(trace_name), compare_names);
    return entry ? (uint32_t)(entry - t->modules) + 1 : 0;
}

/* name 和已声明 ops 连续存放，method_id 直接作偏移。连接可在消费前注销或更新操作表。 */
static uint16_t intern(xbus_trace *t, const xb_conn *c, int count) {
    unsigned hash = 0;
    for (const unsigned char *p = (const unsigned char *)c->name; *p; ++p) hash = hash * 31u + *p;
    uint16_t *hint = &t->recent[hash % 256];
    if (!count && *hint && !strcmp(t->symbols[*hint], c->name)) return *hint;
    if (t->used + 1u + count >= SYMBOLS) return 0;
    *hint = (uint16_t)++t->used;
    xb_copy_name(t->symbols[*hint], c->name);
    for (int i = 0; i < count; ++i) xb_copy_name(t->symbols[++t->used], c->ops[i]);
    return *hint;
}

static void bind_one(xbus_trace *t, xb_conn *c) {
    uint32_t target = c->mid ? lookup(t, c->name) : 0;
    if (target) c->trace_mask |= 1u << t->slot;
    else c->trace_mask &= ~(1u << t->slot);
    c->trace[t->slot].target = target;
    c->trace[t->slot].symbols = intern(t, c, target ? c->op_count : 0);
}

void xb_trace_bind(xbus_broker *b, xb_conn *c) {
    for (xbus_trace *t = b->traces; t; t = t->next) bind_one(t, c);
}

xbus_code xbus_trace_subscribe(xbus_broker *b, const xbus_trace_options *opt, xbus_trace **out) {
    if (!out) return XBUS_ERR_INVALID_ARG;
    *out = NULL;
    if (!b || !opt || !opt->modules || !opt->module_count || opt->module_count > UINT32_MAX ||
        opt->max_body_bytes > XBUS_TRACE_MAX_BODY) return XBUS_ERR_INVALID_ARG;
    xbus_trace *t = xb_aligned_zero(sizeof(*t));
    if (!t) return XBUS_ERR_INTERNAL;
    atomic_init(&t->local_writer, 0);
    atomic_init(&t->published, 0);
    t->count = opt->module_count;
    t->body_limit = opt->max_body_bytes;
    t->modules = calloc(t->count, sizeof(trace_name));
    if (!t->modules) goto oom;
    for (size_t i = 0; i < t->count; ++i) {
        const char *name = opt->modules[i];
        if (!name || !*name || strlen(name) > XB_NAME_MAX) {
            xbus_trace_destroy(t);
            return XBUS_ERR_INVALID_ARG;
        }
        xb_copy_name(t->modules[i], name);
    }
    qsort(t->modules, t->count, sizeof(trace_name), compare_names);
    for (unsigned i = 0; i < RINGS; ++i) {
        trace_ring *q = &t->rings[i];
        q->names = calloc(CAP, sizeof *q->names);
        if (!q->names) goto oom;
        atomic_init(&q->head, 0);
        atomic_init(&q->tail, 0);
        atomic_init(&q->dropped, 0);
        if (t->body_limit && !(q->bodies = calloc(CAP, t->body_limit))) goto oom;
    }
    registry_lock(b);
    unsigned occupied = 0;
    for (xbus_trace *p = b->traces; p; p = p->next) occupied |= 1u << p->slot;
    while (occupied & (1u << t->slot)) ++t->slot;
    if (t->slot == XBUS_TRACE_MAX_READERS || atomic_load(&b->cleaned)) {
        registry_unlock(b);
        xbus_trace_destroy(t);
        return XBUS_ERR_UNAVAILABLE;
    }
    for (int i = 0; i < b->connections.count; ++i) {
        xb_conn *c = b->connections.entries[i];
        if (c->opened && !c->detached) bind_one(t, c);
    }
    t->broker = b;
    t->next = b->traces;
    atomic_store(&b->local_traces[t->slot], t);
    b->traces = t;
    registry_unlock(b);
    *out = t;
    return XBUS_OK;
oom:
    xbus_trace_destroy(t);
    return XBUS_ERR_INTERNAL;
}

void xbus_trace_stop(xbus_trace *t) {
    if (!t || !t->broker) return;
    xbus_broker *b = t->broker;
    registry_lock(b);
    atomic_store(&b->local_traces[t->slot], NULL);
    xbus_trace *head = b->traces;
    if (head == t) b->traces = t->next;
    else {
        while (head->next != t) head = head->next;
        head->next = t->next;
    }
    for (int i = 0; i < b->modules.count; ++i)
        b->modules.entries[i]->trace_mask &= ~(1u << t->slot);
    t->broker = NULL;
    t->next = NULL;
    while (atomic_load(&b->trace_readers)) sched_yield();
    registry_unlock(b);
}

void xbus_trace_destroy(xbus_trace *t) {
    if (!t) return;
    xbus_trace_stop(t);
    for (unsigned i = 0; i < RINGS; ++i) {
        free(t->rings[i].names);
        free(t->rings[i].bodies);
    }
    free(t->modules);
    free(t);
}

void xb_trace_emit(xb_reactor *r, xb_conn *caller, xb_conn *target, const char *dst,
                   int kind, uint64_t id, uint64_t gid, uint32_t method, const char *op,
                   int code, int generated, const char *body, size_t size) {
    int64_t ms = 0;
    for (xbus_trace *t = atomic_load_explicit(&r->broker->traces, memory_order_relaxed); t; t = t->next) {
        const unsigned slot = t->slot;
        const uint32_t index = target ? target->trace[slot].target : lookup(t, dst);
        if (!index) continue;
        trace_ring *q = &t->rings[r->index];
        size_t head = atomic_load_explicit(&q->head, memory_order_relaxed);
        if (head - atomic_load_explicit(&q->tail, memory_order_acquire) == CAP) {
            atomic_fetch_add_explicit(&q->dropped, 1, memory_order_relaxed);
            continue;
        }
        if (!ms) {
            struct timespec now;
            clock_gettime(CLOCK_REALTIME, &now);
            ms = (int64_t)now.tv_sec * 1000 + now.tv_nsec / 1000000;
        }
        size_t i = head % CAP;
        const uint16_t from = caller->trace[slot].symbols;
        const uint16_t base = target ? target->trace[slot].symbols : 0;
        const uint16_t symbol = base && method ? (uint16_t)(base + method) : 0;
        if (!from) xb_copy_name(q->names[i].caller, caller->name);
        if (!symbol) xb_copy_name(q->names[i].op, op ? op : "");
        size_t copy = body && size <= t->body_limit ? size : 0;
        if (copy) memcpy(q->bodies + i * t->body_limit, body, copy);
        q->records[i] = (trace_record){
            .time_ms = ms, .id = id, .gid = gid, .kind = kind, .code = code, .generated = generated,
            .caller_mid = caller->mid, .target_mid = target ? target->mid : 0, .method = method,
            .target = index, .caller = from, .op = symbol, .size = (uint32_t)size, .copied = (uint16_t)copy
        };
        q->records[i].order = atomic_fetch_add_explicit(&t->published, 1, memory_order_relaxed);
        atomic_store_explicit(&q->head, head + 1, memory_order_release);
    }
}

void xb_trace_request(xb_reactor *r, xb_conn *c, xb_conn *target, const xbus_message *m,
                      uint64_t id, uint32_t method, size_t size, int code, int local_state) {
    if (m->kind != XBUS_REQUEST) return;
    if (!local_state)
        xb_trace_emit(r, c, target, m->dst, XBUS_REQUEST, id, code ? 0 : m->req_id,
                      method, m->op, code, 0, m->body, size);
    if (code)
        xb_trace_emit(r, c, target, m->dst, XBUS_REPLY, id, 0, method, m->op, code, 1, NULL, 0);
}

/* 入站即过期尚未解析目标，在这条异常路径单独进入分片。 */
void xb_trace_expired(xb_conn *c, const xbus_message *m, size_t size) {
    if (m->kind != XBUS_REQUEST) return;
    xb_reactor *r = c->owner;
    xbus_broker *b = r->broker;
    xb_route_enter(r);
    if (b->traces) {
        xb_conn *target = xb_routes_find(&b->modules.routes, m->dst_id);
        uint32_t method = target && m->method_id <= (uint32_t)target->op_count ? m->method_id : 0;
        xb_trace_request(r, c, target, m, m->req_id, method, size, XBUS_ERR_TIMEOUT, 0);
    }
    xb_route_leave(r);
}

int xbus_trace_next(xbus_trace *t, xbus_trace_event *out) {
    if (!t || !out) return 0;
    /* 仅成功保留槽的事件取序号。较早的生产者还未发布时，下次再读，
     * 避免直投与通知在 Recorder 中颠倒。读者不持锁，也不阻塞生产者。 */
    for (unsigned shard = 0; shard < RINGS; ++shard) {
        trace_ring *q = &t->rings[shard];
        size_t tail = atomic_load_explicit(&q->tail, memory_order_relaxed);
        if (tail == atomic_load_explicit(&q->head, memory_order_acquire)) continue;
        size_t i = tail % CAP;
        const trace_record *e = &q->records[i];
        if (e->order != t->consumed) continue;
        ++t->consumed;
        out->shard = shard;
        out->time_ms = e->time_ms;
        out->req_id = e->id;
        out->route_id = e->gid;
        out->caller_mid = e->caller_mid;
        out->target_mid = e->target_mid;
        out->method_id = e->method;
        out->kind = e->kind;
        out->code = e->code;
        out->generated = e->generated;
        out->size = e->size;
        out->body_size = e->copied;
        xb_copy_name(out->module, t->modules[e->target - 1]);
        xb_copy_name(out->caller, e->caller ? t->symbols[e->caller] : q->names[i].caller);
        xb_copy_name(out->op, e->op ? t->symbols[e->op] : q->names[i].op);
        if (e->copied) memcpy(out->body, q->bodies + i * t->body_limit, e->copied);
        out->body[e->copied] = '\0';
        atomic_store_explicit(&q->tail, tail + 1, memory_order_release);
        return 1;
    }
    return 0;
}

uint64_t xbus_trace_dropped(const xbus_trace *t) {
    uint64_t count = 0;
    for (unsigned i = 0; t && i < RINGS; ++i)
        count += atomic_load_explicit(&t->rings[i].dropped, memory_order_relaxed);
    return count;
}

/* 本地路径不取任何 Reactor 锁，也不访问可变的连接符号表。
 * 每个订阅使用单独的旁路环；生产者冲突与队满均只累计丢弃数。 */
void xb_trace_local(xbus_broker *b, const char *caller, const char *target, uint32_t mid,
                    uint32_t method, int kind, uint64_t id, uint64_t gid, const char *op,
                    int code, int generated, const char *body) {
    atomic_fetch_add(&b->trace_readers, 1);
    for (unsigned slot = 0; slot < XBUS_TRACE_MAX_READERS; ++slot) {
        xbus_trace *t = atomic_load(&b->local_traces[slot]);
        if (!t) continue;
        unsigned target_index = lookup(t, target);
        if (!target_index) continue;
        trace_ring *q = &t->rings[RINGS - 1];
        if (atomic_exchange_explicit(&t->local_writer, 1, memory_order_acquire)) {
            atomic_fetch_add_explicit(&q->dropped, 1, memory_order_relaxed);
            continue;
        }
        size_t head = atomic_load_explicit(&q->head, memory_order_relaxed);
        if (head - atomic_load_explicit(&q->tail, memory_order_acquire) < CAP) {
            size_t i = head % CAP, size = body ? strlen(body) : 0;
            size_t copy = size <= t->body_limit ? size : 0;
            struct timespec now;
            clock_gettime(CLOCK_REALTIME, &now);
            xb_copy_name(q->names[i].caller, caller);
            xb_copy_name(q->names[i].op, op);
            if (copy) memcpy(q->bodies + i * t->body_limit, body, copy);
            q->records[i] = (trace_record){.time_ms = (int64_t)now.tv_sec * 1000 + now.tv_nsec / 1000000,
                .target = target_index, .target_mid = mid, .method = method, .kind = kind,
                .id = id, .gid = gid, .code = code, .generated = generated,
                .size = (uint32_t)size, .copied = (uint16_t)copy};
            q->records[i].order = atomic_fetch_add_explicit(&t->published, 1, memory_order_relaxed);
            atomic_store_explicit(&q->head, head + 1, memory_order_release);
        } else atomic_fetch_add_explicit(&q->dropped, 1, memory_order_relaxed);
        atomic_store_explicit(&t->local_writer, 0, memory_order_release);
    }
    atomic_fetch_sub(&b->trace_readers, 1);
}
