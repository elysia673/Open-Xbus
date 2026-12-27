/* 只有注册、撤销和缓存安装修改路由表。缓存命中时直接固定边的代际，
 * 生产者按批发布槽位图。回包权与 worker 对正文的使用权分别归还。 */
#include "channel_internal.h"
#include "bus_trace_internal.h"
#include <errno.h>
#include <fcntl.h>
#include <poll.h>
#include <sched.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

enum { ROUTES = 64, COOL_MS = 10000, SPIN_NS = 20000 };
#define BIT(i) (UINT64_C(1) << (i))
_Static_assert(XB_MODULES_MAX == 64 && XB_RING_CAP == 64 && XB_SHM_SLOTS == 64, "address/ticket layout");

/* Endpoint 可跨客户端复用，代际不能在另一个 Broker 内从头计数。 */
static atomic_uint_fast64_t route_serial;

/* 快照只在控制面修改。每次换代废弃 SDK 缓存的索引，不缓存裸连接指针。 */
typedef struct {
    xb_conn *from, *to, *origin;
    uint64_t schema, epoch, leased;
    uint32_t method;
    char op[XB_NAME_MAX + 1];
    atomic_llong last;
    atomic_uint active, sync, pins;
} edge;

typedef struct xb_hot {
    pthread_rwlock_t routes;
    atomic_uint refs;
    xbus_broker *broker;
    xb_conn *stations[XB_MODULES_MAX];
    uint64_t occupied, ready, promoted;
    uint64_t names[256]; /* 哈希只筛选候选位，安装时核对完整名称。 */
    edge edges[ROUTES];
    atomic_bool enabled;
    atomic_uint scanners;
    _Atomic(struct xb_batch *) published[64];
    atomic_uint_fast64_t serial, hits, samples, fallbacks, timeouts, pipeline_hits, pipeline_pending;
    atomic_uint_fast64_t shared_hits, shared_replies, shared_fallbacks, ring_pending, wakes, rejected;
    _Atomic(xb_json_pool *) json_pool;
    atomic_size_t json_budget;
    xbus_hot_stats stats;
} domain;

enum { EDGE_CLOSED = 1u << 30 };
#define STREAM_BUSY BIT(61)
#define STREAM_CANCEL BIT(60)

typedef struct {
    _Atomic uint64_t claim, ticket;
    _Atomic(xbus_channel *) from;
    atomic_uint refs;
    xb_conn *target;
    xb_publish_fn publish;
    void *context, *storage, *movable;
    void (*retain)(void *);
    void (*release)(void *);
    uint64_t id;
    long long deadline;
    char src[XB_NAME_MAX+1], op[XB_NAME_MAX+1];
    const char *body;
    size_t length;
    char *copy;
    struct xb_bulk *stream;
    atomic_size_t capacity;
    uint64_t run_mask; /* 仅批首在队时使用 */
    unsigned route, next_run;
    int sync, synchronous, more;
} job;

typedef struct xb_batch {
    _Alignas(XB_CACHE_LINE) _Atomic uint64_t used;
    atomic_uint live, cursor;
    _Alignas(XB_CACHE_LINE) _Atomic uint64_t head; /* 1 起的索引，0 为空 */
    atomic_bool sleeping;
    _Alignas(XB_CACHE_LINE) uint64_t pending; /* 当前批未执行的槽，仅 worker 修改 */
    unsigned runs; /* 已摘取的后续批次，保持批间 FIFO */
    job entries[64];
} batch;

static batch *new_batch(void) {
    batch *q = xb_aligned_zero(sizeof(*q));
    if (!q) return NULL;
    atomic_init(&q->head, 0);
    atomic_init(&q->used, 0);
    atomic_init(&q->live, 0);
    atomic_init(&q->cursor, 0);
    atomic_init(&q->sleeping, 0);
    for (unsigned i = 0; i < 64; ++i) {
        job *j = &q->entries[i];
        atomic_init(&j->claim, 0);
        atomic_init(&j->ticket, 0);
        atomic_init(&j->refs, 0);
        atomic_init(&j->from, NULL);
        atomic_init(&j->capacity, 0);
    }
    return q;
}

static void drop_body(job *j) {
    if (j->storage) j->release(j->storage);
    j->storage = NULL;
    j->body = NULL;
}

static void free_batch(batch *q) {
    if (!q) return;
    for (unsigned i = 0; i < 64; ++i) {
        drop_body(&q->entries[i]);
        free(q->entries[i].copy);
    }
    free(q);
}

/* 本地邮箱归模块通道，跨进程邮箱归 Broker 端连接。 */
void xb_hot_free_inbox(xb_conn *c) {
    if (c->shared) free_batch(c->inbox);
}

/* 只标记当前模块工作线程，不替换握手确认的调用者身份，也不跨业务线程推断。 */
static _Thread_local xbus_channel *worker;
static _Thread_local xbus_request *current_request;
void xb_hot_worker(xbus_channel *ch) { worker = ch; }

const char *xb_channel_domain(const xbus_channel *ch) { return ch->route_domain; }

/* 不同 Broker 可以发放相同的 mid。旧端未声明实例时只记录入站关系。 */
uint32_t xb_hot_origin(const char *domain) {
    return worker && domain[0] && !strcmp(worker->route_domain, domain) ? worker->self_mid : 0;
}

static unsigned name_bucket(const char *name) {
    unsigned h = 0;
    while (*name) h = h * 33u + (unsigned char)*name++;
    return h & 255;
}

static atomic_uint brokers;
/* 握手槽只随并发握手峰值增长。链指针发布后不再修改，连接只在持有读引用时访问。 */
enum { OFFER_OPEN = 1u << 28, OFFER_BOUND = 1u << 29, OFFER_CLOSED = 1u << 30 };
typedef struct xb_offer_slot {
    struct xb_offer_slot *next;
    atomic_uint state;
    xbus_channel *channel;
} offer_slot;
static _Atomic(offer_slot *) offers;

static offer_slot *reserve_offer(void) {
    offer_slot *head = atomic_load(&offers);
    for (offer_slot *slot = head; slot; slot = slot->next) {
        unsigned free_state = 0;
        if (atomic_compare_exchange_strong(&slot->state, &free_state, OFFER_CLOSED)) return slot;
    }
    offer_slot *slot = malloc(sizeof *slot);
    if (!slot) return NULL;
    atomic_init(&slot->state, OFFER_CLOSED);
    do { slot->next = head; } while (!atomic_compare_exchange_weak(&offers, &head, slot));
    return slot;
}

static int read_offer(offer_slot *slot) {
    unsigned state = atomic_load(&slot->state);
    while (state >= OFFER_OPEN && state < OFFER_BOUND - 1) {
        if (atomic_compare_exchange_weak(&slot->state, &state, state + 1)) return 1;
    }
    return 0;
}

static void close_wake(xbus_channel *ch);

struct xb_hot *xb_hot_create(xbus_broker *b) {
    domain *d = calloc(1, sizeof(*d));
    if (!d || pthread_rwlock_init(&d->routes, NULL)) { free(d); return NULL; }
    atomic_init(&d->refs, 1);
    atomic_init(&d->json_pool, NULL);
    atomic_init(&d->json_budget, XB_MODULES_MAX * XB_RING_CAP);
    atomic_init(&d->scanners, 0);
    atomic_init(&d->enabled, 1);
    for (unsigned i = 0; i < ROUTES; ++i) {
        atomic_init(&d->published[i], NULL);
        atomic_init(&d->edges[i].pins, EDGE_CLOSED);
        atomic_init(&d->edges[i].active, 0);
        atomic_init(&d->edges[i].sync, 0);
        atomic_init(&d->edges[i].last, 0);
    }
    atomic_init(&d->serial, 0);
    atomic_init(&d->hits, 0);
    atomic_init(&d->samples, 0);
    atomic_init(&d->fallbacks, 0);
    atomic_init(&d->timeouts, 0);
    atomic_init(&d->pipeline_hits, 0);
    atomic_init(&d->pipeline_pending, 0);
    atomic_init(&d->shared_hits, 0);
    atomic_init(&d->shared_replies, 0);
    atomic_init(&d->shared_fallbacks, 0);
    atomic_init(&d->ring_pending, 0);
    atomic_init(&d->wakes, 0);
    atomic_init(&d->rejected, 0);

    d->broker = b;
    atomic_fetch_add(&brokers, 1);
    return d;
}

static void release(domain *d) {
    if (atomic_fetch_sub(&d->refs, 1) != 1) return;
    xb_json_pool *pool = atomic_load(&d->json_pool);
    if (pool) pool->destroy(pool->state);
    pthread_rwlock_destroy(&d->routes);
    free(d);
}

void xb_hot_destroy(struct xb_hot *d) {
    if (!d) return;
    atomic_fetch_sub(&brokers, 1);
    pthread_rwlock_wrlock(&d->routes);
    d->broker = NULL;
    pthread_rwlock_unlock(&d->routes);
    release(d);
}

/* 只有同一地址空间、同一次握手的两端能在表内相遇。线上不传指针、fd 或持久标识。
 * 远程连接、旧版 Broker、随机源或唤醒资源不可用时，原协议照常工作。 */
void xb_hot_offer(xbus_channel *ch, int module) {
    if (!atomic_load(&brokers)) return;
    unsigned char bytes[16];
    int fd = open("/dev/urandom", O_RDONLY | O_CLOEXEC);
    if (fd < 0) return;
    ssize_t n = read(fd, bytes, sizeof bytes);
    close(fd);
    if (n != sizeof bytes) return;
    ch->offer_module = module;
    {
        int pair[2];
        if (socketpair(AF_UNIX, SOCK_STREAM, 0, pair)) return;
        for (unsigned i = 0; i < 2; ++i) {
            if (fcntl(pair[i], F_SETFD, FD_CLOEXEC) || xb_set_nonblock(pair[i])) {
                close(pair[0]); close(pair[1]); return;
            }
            xb_set_nosigpipe(pair[i]);
        }
        memcpy(ch->hot_wake, pair, sizeof pair);
    }
    static const char hex[] = "0123456789abcdef";
    for (unsigned i = 0; i < sizeof bytes; ++i) {
        ch->rendezvous[i * 2] = hex[bytes[i] >> 4];
        ch->rendezvous[i * 2 + 1] = hex[bytes[i] & 15];
    }
    offer_slot *slot = reserve_offer();
    if (!slot) {
        ch->rendezvous[0] = 0;
        close_wake(ch);
        return;
    }
    ch->offer_slot = slot;
    slot->channel = ch;
    atomic_store(&slot->state, OFFER_OPEN);
}

static void close_wake(xbus_channel *ch) {
    for (int i = 0; i < 2; ++i) {
        if (ch->hot_wake[i] >= 0) close(ch->hot_wake[i]);
        ch->hot_wake[i] = -1;
    }
}

void xb_hot_finish(xbus_channel *ch) {
    if (!ch->rendezvous[0]) return;
    offer_slot *slot = ch->offer_slot;
    atomic_fetch_or(&slot->state, OFFER_CLOSED);
    while (atomic_load(&slot->state) & (OFFER_OPEN - 1)) sched_yield();
    slot->channel = NULL;
    ch->offer_slot = NULL;
    ch->rendezvous[0] = 0;
    atomic_store(&slot->state, 0);
    if (!ch->hot) close_wake(ch);
}

void xb_hot_bind(xb_conn *c, const cJSON *hello) {
    domain *d = c->broker->hot;
    const cJSON *token = cJSON_GetObjectItemCaseSensitive(hello, "local_offer");
    if (!d || c->shared || !cJSON_IsString(token) || c->transport != XB_TRANSPORT_UNIX ||
        c->forward_only || c->auth_identity[0]) return;
    for (offer_slot *slot = atomic_load(&offers); slot; slot = slot->next) {
        if (!read_offer(slot)) continue;
        xbus_channel *ch = slot->channel;
        if (strcmp(token->valuestring, ch->rendezvous) || strcmp(c->name, ch->name) ||
            !!c->mid != ch->offer_module ||
            (atomic_fetch_or(&slot->state, OFFER_BOUND) & (OFFER_BOUND | OFFER_CLOSED))) {
            atomic_fetch_sub(&slot->state, 1);
            continue;
        }
        pthread_rwlock_wrlock(&d->routes);
        if (c->mid && __builtin_popcountll(d->occupied) >= XB_MODULES_MAX) {
            goto done;
        }
        if (c->mid) {
            ch->batch = new_batch();
            if (!ch->batch) {
                goto done;
            }
            c->inbox = ch->batch;
            unsigned i = (c->mid - 1u) & 63u;
            d->occupied |= BIT(i);
            d->stations[i] = c;
            d->names[name_bucket(c->name)] |= BIT(i);
            atomic_store(&d->published[i], c->inbox);
            c->hot_slot = (int)i;
        }
        ch->hot = d;
        ch->local_conn = c;
        c->local_channel = ch;
        atomic_fetch_add(&d->refs, 1);
done:
        pthread_rwlock_unlock(&d->routes);
        atomic_fetch_sub(&slot->state, 1);
        return;
    }
}

/* 独立模块只有在收到只读映射并显式确认后才能参与热点路由。 */
void xb_hot_activate(xb_conn *c) {
    domain *d = c->broker->hot;
    if (!d || !c->shared || !c->mid) return;
    pthread_rwlock_wrlock(&d->routes);
    if (c->hot_slot < 0 && __builtin_popcountll(d->occupied) < XB_MODULES_MAX) {
        unsigned i = (c->mid - 1u) & 63u;
        if (c->return_plus_one && c->ring_plus_one) c->inbox = new_batch();
        atomic_store(&d->published[i], c->inbox);
        d->stations[i] = c;
        d->names[name_bucket(c->name)] |= BIT(i);
        c->hot_slot = (int)i;
        d->occupied |= BIT(i);
        d->stats.shared_modules |= BIT(i);
        d->stats.shared_bytes += xb_shm_size() * (c->return_plus_one ? 2u : 1u);
        if (c->ready) d->ready |= BIT(i);
    }
    pthread_rwlock_unlock(&d->routes);
}

/* 只有控制面等待已进入的发布者，worker 从不在业务回调中持有 pin。 */
static int retire(domain *d, unsigned i, int force) {
    edge *e = &d->edges[i];
    atomic_fetch_or(&e->pins, EDGE_CLOSED);
    while (atomic_load(&e->pins) != EDGE_CLOSED) sched_yield();
    if (!force && atomic_load(&e->active)) {
        atomic_store(&e->pins, 0);
        return 0;
    }
    d->promoted &= ~BIT(i);
    d->stats.shared_routes &= ~BIT(i);
    d->stats.shared_pending &= ~BIT(i);
    if (e->from->local_channel) atomic_fetch_and(&e->from->local_channel->route_mask, ~BIT(i));
    e->from->outgoing &= ~BIT(i);
    e->to->incoming &= ~BIT(i);
    if (e->origin) e->origin->downstream &= ~BIT(i);
    e->from = e->to = e->origin = NULL;
    ++d->stats.evictions;
    return 1;
}

/* 连接撤销时仍有执行中的任务。任务持有自己的正文，完成发布后才可复用边号。 */
static int install(domain *d, xb_conn *from, xb_conn *origin, xb_conn *to,
                   const char *op, uint64_t schema, unsigned method, long long now) {
    if (!xb_name_fits(op)) return -1;
    uint64_t pool = ~d->promoted;
    while (pool && atomic_load(&d->edges[__builtin_ctzll(pool)].active)) pool &= pool - 1;
    if (!pool) {
        uint64_t mask = d->promoted;
        int victim = -1;
        for (; mask; mask &= mask - 1) {
            unsigned i = __builtin_ctzll(mask);
            edge *e = &d->edges[i];
            if (!(d->stats.shared_pending & BIT(i)) && !atomic_load(&e->active) &&
                (victim < 0 || atomic_load(&e->last) < atomic_load(&d->edges[victim].last)))
                victim = (int)i;
        }
        if (victim < 0) return -1;
        if (!retire(d, victim, 0)) return -1;
        pool = BIT(victim);
    }
    unsigned i = __builtin_ctzll(pool);
    edge *e = &d->edges[i];
    e->from = from;
    e->origin = origin;
    e->to = to;
    e->method = method;
    e->schema = schema;
    e->epoch = atomic_fetch_add_explicit(&route_serial, 1, memory_order_relaxed) + 1;
    e->leased = 0;
    xb_copy_name(e->op, op);
    atomic_store(&e->last, now);
    d->promoted |= BIT(i);
    from->outgoing |= BIT(i);
    to->incoming |= BIT(i);
    if (origin) origin->downstream |= BIT(i);
    if (to->shared) d->stats.shared_routes |= BIT(i);
    ++d->stats.promotions;
    atomic_store(&e->pins, 0);
    if (from->local_channel) atomic_fetch_or(&from->local_channel->route_mask, BIT(i));
    return (int)i;
}

static unsigned method_for(xb_conn *to, const char *op) {
    if (!(to->verbs & xb_verb_bit(op))) return 0;
    for (int i = 0; i < to->op_count; ++i)
        if (!strcmp(to->ops[i], op)) return (unsigned)i + 1;
    return 0;
}

static xb_conn *origin_for(domain *d, uint32_t mid, xb_conn *from) {
    if (!mid) return NULL;
    unsigned i = (mid - 1u) & 63;
    if (!(d->ready & BIT(i))) return NULL;
    xb_conn *c = d->stations[i];
    if (c->mid != mid) return NULL;
    if (from->local_channel && c->local_channel) return c;
    return from->hot_group[0] && !strcmp(from->hot_group, c->hot_group) ? c : NULL;
}

static int matches(const edge *e, xb_conn *from, xb_conn *origin, const xb_submission *s) {
    return e->from == from && e->origin == origin && e->schema == s->schema &&
           !strcmp(e->to->name, s->module) && !strcmp(e->op, s->op);
}

static int pin(edge *e) {
    unsigned n = atomic_load(&e->pins);
    do {
        if (n & EDGE_CLOSED) return 0;
    } while (!atomic_compare_exchange_weak(&e->pins, &n, n + 1));
    return 1;
}

static int install_route(domain *d, xbus_channel *ch, const xb_submission *s) {
    if (!d->enabled || !d->broker || !ch->local_conn || !atomic_load(&d->broker->running)) return -1;
    xb_conn *from = ch->local_conn;
    xb_conn *origin = origin_for(d, s->origin, from);
    if (s->origin && !origin) return -1;
    int index = -1;
    for (uint64_t m = from->outgoing; m; m &= m - 1) {
        unsigned i = __builtin_ctzll(m);
        if (matches(&d->edges[i], from, origin, s)) { index = (int)i; break; }
    }
    if (index < 0) {
        for (uint64_t m = d->ready & d->names[name_bucket(s->module)]; m; m &= m - 1) {
            xb_conn *to = d->stations[__builtin_ctzll(m)];
            if (strcmp(to->name, s->module)) continue;
            if (to == origin || !to->inbox)
                return -1;
            unsigned method = method_for(to, s->op);
            if (!method) return -1;
            index = install(d, from, origin, to, s->op, s->schema, method, xb_now_ms());
            break;
        }
    }
    if (index < 0 || !d->edges[index].to->inbox) return -1;
    return index;
}

/* 绑定句柄命中时只做数值寻址。旧位可能已经被其他连接使用，须先固定并复查。 */
static int resolve(domain *d, xbus_channel *ch, const xb_submission *s) {
    if (!atomic_load(&d->enabled)) return -1;
    uint64_t mask = atomic_load(&ch->route_mask);
    while (mask) {
        unsigned i = s->route && (mask & BIT(s->route & 63)) ?
            (unsigned)(s->route & 63) : (unsigned)__builtin_ctzll(mask);
        mask &= ~BIT(i);
        edge *e = &d->edges[i];
        if (!pin(e)) continue;
        if (e->from->local_channel == ch && e->schema == s->schema &&
            (e->origin ? e->origin->mid : 0) == s->origin &&
            ((s->route && s->route == ((e->epoch << 6) | i)) ||
             (!strcmp(e->to->name, s->module) && !strcmp(e->op, s->op))) &&
            atomic_load(&d->broker->running)) return (int)i;
        atomic_fetch_sub(&e->pins, 1);
    }
    pthread_rwlock_wrlock(&d->routes);
    int i = install_route(d, ch, s);
    if (i >= 0 && !pin(&d->edges[i])) i = -1;
    pthread_rwlock_unlock(&d->routes);
    return i;
}

/* 字节只用于唤醒，队列和完成票才是状态来源。空读竞争可以重查状态，
 * EOF 或永久错误则不能继续在失效的描述符上轮询。 */
static int consume_wake(int fd) {
    char buf[64];
    ssize_t n;
    do { n = read(fd, buf, sizeof buf); } while (n < 0 && errno == EINTR);
    return n > 0 || (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK));
}

static void wake_fd(int fd) {
    ssize_t n;
    do { n = write(fd, "!", 1); } while (n < 0 && errno == EINTR);
}

/* 通道读者和发布者各持一份引用。超时只丢弃本次等待对象，
 * 已取得回包权的线程仍可独立完成清理，不能写入下一次调用的结果。 */
typedef struct xb_sync_wait {
    atomic_uint refs;
    atomic_bool sleeping;
    _Atomic uint64_t done;
    xbus_message result;
    xbus_code code;
} sync_wait;

static void sync_release(sync_wait *w) {
    if (!w || atomic_fetch_sub_explicit(&w->refs, 1, memory_order_acq_rel) != 1) return;
    xbus_message_free(&w->result);
    free(w);
}

static sync_wait *sync_acquire(xbus_channel *ch) {
    sync_wait *w = ch->sync_cache;
    if (w && atomic_load_explicit(&w->refs, memory_order_acquire) != 1) {
        ch->sync_cache = NULL;
        sync_release(w);
        w = NULL;
    }
    if (!w) {
        w = calloc(1, sizeof *w);
        if (!w) return NULL;
        atomic_init(&w->refs, 1);
        atomic_init(&w->sleeping, 0);
        atomic_init(&w->done, 0);
        ch->sync_cache = w;
    }
    w->code = XBUS_OK;
    atomic_store(&w->done, 0);
    atomic_fetch_add_explicit(&w->refs, 1, memory_order_relaxed);
    return w;
}

static void sync_publish(xbus_channel *ch, sync_wait *w, uint64_t ticket, int code,
                         const char *body, char **owned) {
    xbus_message *m = &w->result;
    m->kind = XBUS_REPLY;
    m->req_id = ticket;
    m->error_code = code;
    if (body && owned) {
        m->body = *owned;
        *owned = NULL;
    } else if (body && !(m->body = strdup(body))) w->code = XBUS_ERR_INTERNAL;
    atomic_store(&w->done, ticket);
    if (atomic_exchange(&w->sleeping, 0)) wake_fd(ch->hot_wake[1]);
    sync_release(w);
}

static void put_job(batch *q, unsigned i) {
    job *j = &q->entries[i];
    if (atomic_fetch_sub(&j->refs, 1) != 1) return;
    drop_body(j);
    atomic_fetch_and_explicit(&q->used, ~BIT(i), memory_order_release);
}

/* 先摘取回包权。执行中和已排队的正文仍由 worker 持有，取消不会提前归还。 */
static int take_job(job *j, uint64_t id) {
    return id && atomic_compare_exchange_strong(&j->claim, &id, 0);
}

static void finish_job(domain *d, batch *q, unsigned i, int code, const char *body,
                       int generated, char **owned) {
    job *j = &q->entries[i];
    xbus_channel *from = atomic_load(&j->from);
    xb_conn *to = j->target;
    edge *e = &d->edges[j->route];
    uint64_t ticket = atomic_load(&j->ticket);
    if (xb_now_ms() >= j->deadline) { code = XBUS_ERR_TIMEOUT; body = NULL; generated = 1; }
    XB_TRACE_LOCAL(d->broker, j->src, to->name, to->mid, e->method, XBUS_REPLY,
                   ticket, j->id, j->op, code, generated, body);
    if (to->shared) atomic_fetch_sub(&d->ring_pending, 1);
    if (j->synchronous) atomic_fetch_sub(&e->sync, 1);
    else atomic_fetch_sub(&d->pipeline_pending, 1);
    atomic_fetch_add_explicit(&d->broker->counters[to->owner->index].replies, 1, memory_order_relaxed);
    atomic_fetch_sub(&e->active, 1);
    if (j->synchronous && !j->sync && code == XBUS_ERR_TIMEOUT) atomic_fetch_add(&d->timeouts, 1);
    if (j->sync && owned) {
        // 本地 handler 已经返回，回复有独立的存储，先归还任务槽。
        sync_wait *w = j->context;
        put_job(q, i);
        sync_publish(from, w, ticket, code, body, owned);
    } else {
        xb_publish_fn publish = j->publish;
        void *context = j->context, *movable = j->movable;
        int more = j->more && !j->synchronous && !code;
        struct xb_bulk *stream = j->stream;
        j->movable = NULL;
        j->stream = NULL;
        // 移交最后一个正文引用。提前回复时 worker 仍持有另一份，不能提前释放。
        void *storage = NULL;
        void (*release_storage)(void *) = j->release;
        if (atomic_load(&j->refs) == 1) {
            storage = j->storage;
            j->storage = NULL;
        } else if (j->storage) {
            storage = j->storage;
            j->retain(storage);
        }
        put_job(q, i);
        if (publish) publish(context, ticket, code, body, body ? movable : NULL, more);
        else sync_publish(from, context, ticket, code, body, NULL);
        if (storage) release_storage(storage);
        xb_bulk_release(stream);
    }
    atomic_fetch_sub(&from->deliveries, 1);
    atomic_fetch_sub(&q->live, 1);
}

static void cancel_jobs(domain *d, batch *q, xbus_channel *from, uint64_t ticket, int code) {
    if (!q) return;
    for (uint64_t m = atomic_load(&q->used); m; m &= m - 1) {
        unsigned i = __builtin_ctzll(m);
        job *j = &q->entries[i];
        uint64_t id = atomic_load(&j->claim);
        while (id && !(id & STREAM_CANCEL)) {
            if ((from && atomic_load(&j->from) != from) ||
                (ticket && atomic_load(&j->ticket) != ticket)) break;
            /* 分块接收者独占拼装缓存。撤销只置位，由它在本片结束时释放。 */
            uint64_t next = (id & STREAM_BUSY) ? id | STREAM_CANCEL : 0;
            if (!atomic_compare_exchange_weak(&j->claim, &id, next)) continue;
            if (!next) finish_job(d, q, i, code, NULL, 1, NULL);
            break;
        }
    }
}

static void cancel_source(domain *d, xbus_channel *ch, uint64_t ticket, int code) {
    if (!atomic_load(&ch->deliveries)) return;
    atomic_fetch_add(&d->scanners, 1);
    for (unsigned i = 0; i < 64; ++i)
        cancel_jobs(d, atomic_load(&d->published[i]), ch, ticket, code);
    atomic_fetch_sub(&d->scanners, 1);
}

void xb_cancel_local(xbus_channel *ch, uint64_t ticket) {
    if (ch->hot) cancel_source(ch->hot, ch, ticket, XBUS_ERR_CANCELLED);
}

/* 控制面先封闭入队，再收回所有回包权。只等待短暂的发布操作，不等待业务回调。 */
static void withdraw(domain *d, xb_conn *c) {
    if (c->hot_slot >= 0) {
        d->ready &= ~BIT(c->hot_slot);
        xb_json_pool *pool = atomic_load(&d->json_pool);
        if (pool) pool->withdraw(pool->state, (unsigned)c->hot_slot);
    }
    while (c->outgoing | c->incoming | c->downstream)
        retire(d, __builtin_ctzll(c->outgoing | c->incoming | c->downstream), 1);
    if (c->inbox) {
        cancel_jobs(d, c->inbox, NULL, 0, XBUS_ERR_UNAVAILABLE);
        while (atomic_load(&c->inbox->live)) sched_yield();
    }
    if (c->local_channel && !c->mid) {
        cancel_source(d, c->local_channel, 0, XBUS_ERR_UNAVAILABLE);
        while (atomic_load(&c->local_channel->deliveries)) sched_yield();
    }
}

void xb_hot_refresh(xb_conn *c, int publish) {
    domain *d = c->broker->hot;
    if (!d) return;
    pthread_rwlock_wrlock(&d->routes);
    if (c->hot_slot >= 0) {
        if (publish && c->ready) d->ready |= BIT(c->hot_slot);
        else withdraw(d, c);
    }
    pthread_rwlock_unlock(&d->routes);
}

static void detach(domain *d, xb_conn *c) {
    if (!c || (!c->local_channel && c->hot_slot < 0 && !c->outgoing)) return;
    if (c->hot_slot >= 0 && d->stations[c->hot_slot] != c) c->hot_slot = -1;
    withdraw(d, c);
    if (c->hot_slot >= 0) {
        unsigned i = (unsigned)c->hot_slot;
        atomic_store(&d->published[i], NULL);
        while (atomic_load(&d->scanners)) sched_yield();
        if (d->stats.shared_modules & BIT(i)) {
            d->stats.shared_modules &= ~BIT(i);
            d->stats.shared_bytes -= xb_shm_size() * (c->return_plus_one ? 2u : 1u);
        }
        d->occupied &= ~BIT(i);
        d->names[name_bucket(c->name)] &= ~BIT(i);
        d->stations[i] = NULL;
        c->hot_slot = -1;
    }
    if (c->local_channel) {
        c->local_channel->local_conn = NULL;
        c->inbox = NULL;
        c->local_channel = NULL;
    }
}

void xb_hot_unbind(xb_conn *c) {
    domain *d = c->broker ? c->broker->hot : NULL;
    if (!d) return;
    pthread_rwlock_wrlock(&d->routes);
    detach(d, c);
    pthread_rwlock_unlock(&d->routes);
}

void xb_hot_disconnect(xbus_channel *ch) {
    domain *d = ch->hot;
    if (!d) return;
    pthread_rwlock_wrlock(&d->routes);
    detach(d, ch->local_conn);
    pthread_rwlock_unlock(&d->routes);
}

void xb_hot_close(xbus_channel *ch) {
    sync_release(ch->sync_cache);
    close_wake(ch);
    free_batch(ch->batch);
    if (ch->hot) release(ch->hot);
}

/* CAS 一次预留整个批次。共享环使用连续记录，内存队列可以使用离散空槽。 */
static unsigned reserve_jobs(batch *q, unsigned count, int ipc, unsigned *pos, uint64_t *reserved) {
    uint64_t used = atomic_load(&q->used);
    for (;;) {
        uint64_t available = ~used, mask = 0;
        if (!available) return 0;
        unsigned start = atomic_load(&q->cursor) & 63;
        uint64_t tail = available & (~UINT64_C(0) << start);
        start = __builtin_ctzll(tail ? tail : available);
        unsigned n = 0;
        while (n < count && available) {
            unsigned i = ipc ? (start + n) & 63 : __builtin_ctzll(available);
            if (!(available & BIT(i))) break;
            available &= ~BIT(i);
            mask |= BIT(i);
            pos[n++] = i;
        }
        if (atomic_compare_exchange_weak(&q->used, &used, used | mask)) {
            *reserved = mask;
            if (ipc) atomic_store(&q->cursor, (start + n) & 63);
            return n;
        }
    }
}

/* 一批只发布一个描述符。不同批不能简单 OR：先归还的低位可能比高位请求更晚提交。 */
static void enqueue(batch *q, uint64_t mask, int wake) {
    unsigned first = __builtin_ctzll(mask);
    job *leader = &q->entries[first];
    leader->run_mask = mask;
    uint64_t old = atomic_load(&q->head);
    do { leader->next_run = (unsigned)old; }
    while (!atomic_compare_exchange_weak(&q->head, &old, first + 1));
    if (!old && atomic_exchange(&q->sleeping, 0)) wake_fd(wake);
}

static unsigned submit_run(domain *d, unsigned index, xbus_channel *ch, xb_submission *s,
                           unsigned count, xb_publish_fn publish, void *ctx) {
    edge *e = &d->edges[index];
    xb_conn *to = e->to;
    batch *q = to->inbox;
    int ipc = to->shared != NULL;
    int sync = !publish;
    int synchronous = sync || s->synchronous;
    if (ipc) {
        unsigned fit = 0;
        while (fit < count && s[fit].length <= XB_SHM_BYTES) ++fit;
        if (!fit) {
            atomic_fetch_add(&d->shared_fallbacks, count);
            return 0;
        }
        count = fit;
    }
    unsigned pos[XB_RING_CAP];
    uint64_t reserved;
    unsigned n = reserve_jobs(q, count, ipc, pos, &reserved);
    if (!n) {
        if (ipc) atomic_fetch_add(&d->shared_fallbacks, 1);
        /* 未发布的请求交还统一发送端，普通帧仍可解开占满邮箱的延迟回复。 */
        return 0;
    }
    uint64_t first = (ipc ? XB_RING_TAG : XB_HOT_TICKET) |
        ((atomic_fetch_add_explicit(&d->serial, 1, memory_order_relaxed) << 7) &
         (STREAM_CANCEL - 1)) | pos[0];
    if (!ipc && sync) {
        job *j = &q->entries[pos[0]];
        if (atomic_load(&j->capacity) <= s->length) {
            size_t cap = 256;
            while (cap < s->length) cap *= 2;
            char *buf = realloc(j->copy, cap + 1);
            if (!buf) {
                atomic_fetch_and(&q->used, ~BIT(pos[0]));
                return 0;
            }
            j->copy = buf;
            atomic_store(&j->capacity, cap + 1);
        }
        memcpy(j->copy, s->body, s->length + 1);
        j->body = j->copy;
    }
    atomic_fetch_add(&q->live, n);
    atomic_fetch_add(&ch->deliveries, n);
    atomic_fetch_add(&e->active, n);
    if (synchronous) atomic_fetch_add(&e->sync, n);
    else atomic_fetch_add(&d->pipeline_pending, n);
    if (ipc) atomic_fetch_add(&d->ring_pending, n);
    for (unsigned k = 0; k < n; ++k) {
        unsigned i = pos[k];
        job *j = &q->entries[i];
        j->target = to;
        j->publish = publish;
        j->context = s[k].storage ? s[k].storage : ctx;
        j->id = ipc ? first + k : (first & ~UINT64_C(63)) | i;
        j->deadline = s[k].deadline;
        j->length = s[k].length;
        j->route = index;
        j->sync = sync;
        j->synchronous = synchronous;
        j->more = 0;
        xb_copy_name(j->src, ch->name);
        xb_copy_name(j->op, s[k].op);
        if (ipc) xb_ring_write(to->shared, j->id, ch->name, &s[k]);
        if (!sync) {
            s[k].retain(s[k].storage);
            j->storage = s[k].storage;
            j->retain = s[k].retain;
            j->release = s[k].release;
            j->body = s[k].body;
        }
        atomic_store(&j->refs, ipc ? 1 : 2);
        atomic_store(&j->from, ch);
        atomic_store(&j->ticket, s[k].ticket);
        XB_TRACE_LOCAL(d->broker, j->src, to->name, to->mid, e->method, XBUS_REQUEST,
                       s[k].ticket, j->id, j->op, 0, 0, s[k].body);
        atomic_store(&j->claim, j->id);
    }
    if (ipc && xb_conn_ring_wake(to, first, n) != XBUS_OK) {
        // 数据报具有原子发送语义，失败时模块尚未收到此批通知。
        for (unsigned k = 0; k < n; ++k) {
            if (!take_job(&q->entries[pos[k]], first + k)) continue;
            finish_job(d, q, pos[k], XBUS_ERR_UNAVAILABLE, NULL, 1, NULL);
        }
        atomic_fetch_add(&d->rejected, n);
    } else {
        if (ipc) {
            atomic_fetch_add(&d->shared_hits, n);
            atomic_fetch_add(&d->wakes, 1);
        } else {
            if (synchronous) atomic_fetch_add(&d->hits, n);
            else atomic_fetch_add(&d->pipeline_hits, n);
            enqueue(q, reserved, to->local_channel->hot_wake[1]);
        }
        atomic_fetch_add_explicit(&d->broker->counters[to->owner->index].requests, n, memory_order_relaxed);
    }
    atomic_store(&e->last, xb_now_ms());
    for (unsigned k = 0; k < n; ++k) {
        s[k].local = 1;
        s[k].route = (e->epoch << 6) | index;
    }
    return n;
}
static int eligible(const xb_submission *s, long long now) {
    return s->schema && s->length && s->length <= XBUS_ASSEMBLY_MAX && !s->operation_id &&
        s->deadline > now && xb_name_fits(s->op) && s->module && strcmp(s->op, "state") && strcmp(s->module, "bus");
}

void xb_submit_local(xbus_channel *ch, xb_submission *items, unsigned n, xb_publish_fn publish, void *ctx) {
    domain *d = ch->hot;
    if (!d || atomic_load(&ch->closed)) return;
    for (unsigned k = 0; k < n;) {
        xb_submission *s = &items[k];
        long long now = xb_now_ms();
        if (!eligible(s, now)) { ++k; continue; }
        unsigned run = 1;
        while (run < XB_RING_CAP && k + run < n && eligible(&s[run], now) &&
               s[run].synchronous == s->synchronous &&
               (s[run].length <= XB_SHM_BYTES) == (s->length <= XB_SHM_BYTES) &&
               s[run].schema == s->schema && s[run].origin == s->origin &&
               !strcmp(s->module, s[run].module) && !strcmp(s->op, s[run].op)) ++run;
        if (s->synchronous) atomic_fetch_add(&d->samples, run);
        int index = resolve(d, ch, s);
        unsigned sent = index < 0 ? 0 : submit_run(d, (unsigned)index, ch, s, run, publish, ctx);
        if (index >= 0) atomic_fetch_sub(&d->edges[index].pins, 1);
        if (!sent && s->synchronous) atomic_fetch_add(&d->fallbacks, run);
        k += sent ? sent : run;
    }
}

static uint64_t now_ns(void) {
    struct timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
    return (uint64_t)t.tv_sec * 1000000000 + t.tv_nsec;
}

static void spin(_Atomic uint64_t *word) {
    uint64_t end = now_ns() + SPIN_NS;
    do {
        for (unsigned i = 0; i < 32; ++i)
            if (atomic_load_explicit(word, memory_order_acquire)) return;
    } while (now_ns() < end);
}

int xb_hot_call(xbus_channel *ch, xbus_message *req, xbus_message *reply, size_t len,
                uint64_t schema, long long deadline, xbus_code *rc) {
    domain *d = ch->hot;
    if (!d || !req->body || !req->dst || !req->op || !deadline || !req->timeout_ms ||
        req->operation_id || req->operation_source || (worker && worker->hot != d)) return 0;
    xb_submission s = {.module = req->dst, .op = req->op, .body = req->body, .length = len,
        .schema = schema, .origin = xb_hot_origin(ch->route_domain), .deadline = deadline};
    if (!eligible(&s, xb_now_ms())) return 0;
    atomic_fetch_add(&d->samples, 1);
    sync_wait *w = sync_acquire(ch);
    if (!w) {
        atomic_fetch_add(&d->fallbacks, 1);
        return 0;
    }
    if (!++ch->sync_ticket) ++ch->sync_ticket;
    s.ticket = ch->sync_ticket;
    xb_submit_local(ch, &s, 1, NULL, w);
    if (!s.local) {
        sync_release(w); /* 未投递，没有发布者。 */
        atomic_fetch_add(&d->fallbacks, 1);
        return 0;
    }
    spin(&w->done);
    int wake_ok = 1;
    while (atomic_load(&w->done) != s.ticket) {
        long long left = deadline - xb_now_ms();
        if (!wake_ok || left <= 0) {
            /* 截止后不再等待完成信号。STREAM_BUSY 只标记取消，交由当前片的持有者释放。 */
            ch->sync_cache = NULL;
            sync_release(w);
            xb_cancel_local(ch, s.ticket);
            *rc = left <= 0 ? XBUS_ERR_TIMEOUT : XBUS_ERR_CLOSED;
            if (*rc == XBUS_ERR_TIMEOUT) atomic_fetch_add(&d->timeouts, 1);
            return 1;
        }
        atomic_store(&w->sleeping, 1);
        if (atomic_load(&w->done) != s.ticket) {
            struct pollfd fd = {ch->hot_wake[0], POLLIN, 0};
            int n = poll(&fd, 1, (int)left);
            if (n > 0) wake_ok = consume_wake(fd.fd);
            else if (n < 0 && errno != EINTR) wake_ok = 0;
        }
        atomic_store(&w->sleeping, 0);
    }
    *reply = w->result;
    w->result = (xbus_message){0};
    *rc = w->code;
    if (*rc == XBUS_ERR_TIMEOUT || reply->error_code == XBUS_ERR_TIMEOUT) atomic_fetch_add(&d->timeouts, 1);
    return 1;
}

/* 只在模块 worker 的 C++ handler 返回处调用。worker 的引用保证 j 在这里仍有效。
 * 取得完成权后才可移动字符串，取消或延迟回复不能同时修改它。 */
int xb_hot_complete_cpp(xbus_request *r, const char *body, size_t len, void *movable) {
    if (current_request != r || !worker || worker != r->channel || !worker->batch ||
        (r->req_id & XB_RING_TAG) != XB_HOT_TICKET) return 0;
    batch *q = worker->batch;
    unsigned i = r->req_id & 63;
    job *j = &q->entries[i];
    if (j->sync || j->id != r->req_id) return 0;
    r->deferred = 1;
    if (take_job(j, r->req_id)) {
        // 与已通过校验的请求逐字节相同时复用校验结果。
        if ((len != j->length || memcmp(body, j->body, len)) && !xb_body_is_json(body)) {
            r->error_code = XBUS_ERR_INVALID_ARG;
            body = NULL;
        }
        j->movable = movable;
        /* 只有拿到回包权的 worker 能读取 pending。提前、延迟和撤销均独立发布。 */
        j->more = q->pending != 0;
        current_request = NULL;
        put_job(q, i);
        finish_job(worker->hot, q, i, r->error_code, body, 0, NULL);
    }
    return 1;
}

int xb_hot_reply(xbus_channel *ch, const xbus_message *msg, size_t len, xbus_code *rc) {
    if (!ch->batch || !(msg->req_id & XB_HOT_TICKET) || !ch->is_module) return 0;
    batch *q = ch->batch;
    unsigned i = msg->req_id & 63;
    if (!len && msg->body && !xb_body_is_json(msg->body)) { *rc = XBUS_ERR_INVALID_ARG; return 1; }
    job *j = &q->entries[i];
    *rc = XBUS_ERR_CLOSED;
    if (take_job(j, msg->req_id)) {
        *rc = xb_now_ms() >= j->deadline ? XBUS_ERR_TIMEOUT : XBUS_OK;
        if ((len ? len : msg->body ? strlen(msg->body) : 0) > XBUS_ASSEMBLY_MAX) *rc = XBUS_ERR_TOO_LARGE;
        finish_job(ch->hot, q, i, *rc ? (int)*rc : msg->error_code,
                   *rc ? NULL : msg->body, *rc != XBUS_OK, NULL);
    }
    return 1;
}

void xb_ring_reply(xb_conn *c, const xbus_message *msg, unsigned slot) {
    batch *q = c->inbox;
    if (!q || (msg->req_id & (STREAM_BUSY | STREAM_CANCEL))) return;
    domain *d = c->broker->hot;
    unsigned i = msg->req_id & 63;
    job *j = &q->entries[i];
    if (msg->kind >= XBUS_STREAM_OPEN) {
        uint64_t id = msg->req_id, busy = id | STREAM_BUSY;
        int valid = atomic_compare_exchange_strong(&j->claim, &id, busy);
        int code = 0;
        const char *body = NULL;
        int aborted = msg->kind == XBUS_STREAM_CANCEL || msg->kind == XBUS_STREAM_ERROR;
        int rc = !valid ? XBUS_ERR_CLOSED : aborted ? (msg->error_code ? msg->error_code : XBUS_ERR_CLOSED) :
            xb_now_ms() >= j->deadline ? XBUS_ERR_TIMEOUT :
            xb_bulk_receive(c, &j->stream, msg, &body, &code);
        if (valid) {
            if (!atomic_compare_exchange_strong(&j->claim, &busy, (rc || body) ? 0 : id)) {
                atomic_store(&j->claim, 0);
                rc = XBUS_ERR_CANCELLED;
                body = NULL;
            }
            if (rc || body) finish_job(d, q, i, rc ? rc : code, body, !!rc, NULL);
        }
        if (rc && !aborted && (valid || msg->kind == XBUS_STREAM_OPEN)) {
            xbus_message error = {.kind = XBUS_STREAM_ERROR, .req_id = msg->req_id, .error_code = rc};
            (void)xb_conn_send_control_message(c, &error);
        }
        return;
    }
    if (!take_job(j, msg->req_id)) return;
    char snapshot[XB_SHM_BYTES + 1];
    size_t len = 0;
    int code = msg->error_code;
    const char *body = msg->body;
    if (slot) {
        xbus_code rc = slot == XB_SHM_SLOTS + i + 1 && !msg->body && c->return_plus_one ?
            xb_shm_snapshot(c->return_plus_one - 1, slot, msg->req_id, snapshot, &len) : XBUS_ERR_PROTOCOL;
        if (rc != XBUS_OK) code = rc;
        else atomic_fetch_add(&d->shared_replies, 1);
        body = rc == XBUS_OK ? snapshot : NULL;
    }
    finish_job(d, q, i, code, body, 0, NULL);
}

static int refill(batch *q) {
    if (q->pending || q->runs) return 1;
    unsigned list = (unsigned)atomic_exchange(&q->head, 0);
    while (list) {
        job *j = &q->entries[list - 1];
        unsigned next = j->next_run;
        j->next_run = q->runs;
        q->runs = list;
        list = next;
    }
    return q->runs != 0;
}

int xb_hot_dispatch(xbus_channel *ch) {
    batch *q = ch->batch;
    if (!q || atomic_exchange(&ch->reading, 1)) return 0;
    int buffered = ch->reader.len != ch->reader.used;
    atomic_store(&ch->reading, 0);
    if (buffered) return 0;
    if (!refill(q) || ch->hot_batch) {
        ch->hot_batch = 0;
        atomic_store(&q->sleeping, 1);
        int timeout = refill(q) ? 0 : 200;
        struct pollfd fds[2] = {{ch->fd, POLLIN, 0}, {ch->hot_wake[0], POLLIN, 0}};
        int n = poll(fds, 2, timeout);
        atomic_store(&q->sleeping, 0);
        if (n > 0 && fds[1].revents && !consume_wake(fds[1].fd) && !refill(q)) return 0;
        if (n > 0 && fds[0].revents) return 0;
        if (!refill(q)) return 1;
    }
    /* 只消费本次 exchange 取得的快照，后续生产者不会饿死帧通道。 */
    ch->hot_batch = 1;
    while ((q->pending || q->runs) && !atomic_load(&ch->closed)) {
        if (!q->pending) {
            /* 批首一旦被执行就可能复用，先把描述符完整取走。 */
            const job *leader = &q->entries[q->runs - 1];
            q->pending = leader->run_mask;
            q->runs = leader->next_run;
        }
        unsigned i = __builtin_ctzll(q->pending);
        q->pending &= q->pending - 1;
        job *j = &q->entries[i];
        long long left = j->deadline - xb_now_ms();
        if (!atomic_load(&j->claim) || left <= 0) {
            if (take_job(j, j->id)) finish_job(ch->hot, q, i, XBUS_ERR_TIMEOUT, NULL, 1, NULL);
            put_job(q, i);
            continue;
        }
        xbus_request req = {.kind = XBUS_REQUEST, .req_id = j->id, .src = j->src, .dst = ch->name,
            .op = j->op, .body = j->body, .timeout_ms = j->deadline == INT64_MAX ? XB_TIMEOUT_INFINITE : (uint32_t)left,
            .channel = ch, .user = ch->user};
        current_request = &req;
        int code = ch->handler ? ch->handler(&req) : XBUS_ERR_NOT_SUPPORTED;
        if (!current_request) { free(req.reply_body); continue; }
        current_request = NULL;
        if (req.error_code) code = req.error_code;
        if (!req.deferred && take_job(j, j->id)) {
            if (req.reply_body && (strlen(req.reply_body) > XBUS_ASSEMBLY_MAX || !xb_body_is_json(req.reply_body))) {
                code = strlen(req.reply_body) > XBUS_ASSEMBLY_MAX ? XBUS_ERR_TOO_LARGE : XBUS_ERR_INVALID_ARG;
                free(req.reply_body);
                req.reply_body = NULL;
            }
            j->more = q->pending != 0;
            put_job(q, i);
            finish_job(ch->hot, q, i, code, req.reply_body, 0, &req.reply_body);
        } else put_job(q, i);
        free(req.reply_body);
    }
    if (ch->hb_interval_ms > 0) ch->hb_last_alive_ms = xb_now_ms();
    if (!q->pending && !q->runs) spin(&q->head);
    return 1;
}

/* 非宿主进程中的调用方仍走普通入站校验，在 Broker -> 模块这一跳复用
 * 按 pending 归还的独立槽，深度与直接环一致。该区域和直接环互不覆盖。 */
unsigned xb_hot_share(xb_pending *p, uint32_t method, uint32_t schema, const xbus_message *m,
                      size_t len, long long deadline) {
    xb_conn *from = p->caller, *to = p->target;
    domain *d = from->broker->hot;
    if (!d || !to->shared || !from->shared_peer || (!deadline && m->timeout_ms != XB_TIMEOUT_INFINITE) ||
        m->kind != XBUS_REQUEST || m->operation_id || m->operation_source ||
        !m->body || !len || len > XB_SHM_BYTES || !method || method > (unsigned)to->op_count ||
        (m->dst_id && m->dst_id != to->mid) || (m->method_id && m->method_id != method) ||
        from->mid || from->forward_only || from->auth_identity[0]) return 0;
    /* 直接使用本次路由解析出的声明表条目，数字寻址无需再按 op 查表。 */
    const char *op = to->ops[method - 1];
    if (!strcmp(op, "state")) return 0;
    pthread_rwlock_wrlock(&d->routes);
    long long now = xb_now_ms();
    if (!d->enabled || to->hot_slot < 0 || !(d->ready & BIT(to->hot_slot)) ||
        (deadline && now >= deadline) || to->shared_used == UINT64_MAX) goto fallback;
    xb_conn *origin = origin_for(d, m->src_id, from);
    if (origin == to) goto fallback;
    int i = -1;
    for (uint64_t mask = from->outgoing; mask; mask &= mask - 1) {
        unsigned k = __builtin_ctzll(mask);
        edge *e = &d->edges[k];
        if (e->to == to && e->origin == origin && e->schema == schema && e->method == method) {
            i = (int)k;
            break;
        }
    }
    if (i < 0) i = install(d, from, origin, to, op, schema, method, now);
    if (i < 0) goto fallback;
    uint64_t available = ~to->shared_used;
    uint64_t tail = available & (UINT64_MAX << to->shared_cursor);
    unsigned index = __builtin_ctzll(tail ? tail : available);
    to->shared_cursor = (index + 1) % XB_SHM_SLOTS;
    atomic_store(&d->edges[i].last, now);
    p->shared_route = (d->edges[i].epoch << 6) | (unsigned)i;
    d->edges[i].leased |= BIT(index);
    to->shared_used |= BIT(index);
    d->stats.shared_pending |= BIT(i);
    pthread_rwlock_unlock(&d->routes);
    /* 外层分片访问期间固定 pending 和目标连接，槽已独占。正文复制无需占用控制面写锁。 */
    xb_shm_write(to->shared, index + 1, m->req_id, m->body, len);
    atomic_fetch_add(&d->shared_hits, 1);
    return index + 1;
fallback:
    atomic_fetch_add(&d->shared_fallbacks, 1);
    pthread_rwlock_unlock(&d->routes);
    return 0;
}

void xb_hot_count_reply(xb_conn *c) {
    atomic_fetch_add(&c->broker->hot->shared_replies, 1);
}

void xb_hot_return(xb_pending *p) {
    xb_conn *to = p->target;
    domain *d = to->broker->hot;
    pthread_rwlock_wrlock(&d->routes);
    /* 槽由 pending 独占。路由先被撤销时，不修改新代路由的租用位图。 */
    uint64_t bit = BIT(p->shared_slot - 1);
    to->shared_used &= ~bit;
    unsigned i = (unsigned)(p->shared_route & 63);
    edge *e = &d->edges[i];
    if (e->to == to && ((e->epoch << 6) | i) == p->shared_route) {
        e->leased &= ~bit;
        if (!e->leased) d->stats.shared_pending &= ~BIT(i);
    }
    p->shared_slot = 0;
    pthread_rwlock_unlock(&d->routes);
}

void xb_hot_maintain(xbus_broker *b, long long now) {
    domain *d = b->hot;
    if (!d) return;
    pthread_rwlock_wrlock(&d->routes);
    xb_json_pool *pool = atomic_load(&d->json_pool);
    if (pool) pool->update(pool->state, d->json_budget, now, 0);
    for (uint64_t mask = d->promoted; mask; mask &= mask - 1) {
        unsigned i = __builtin_ctzll(mask);
        edge *e = &d->edges[i];
        if (!atomic_load(&e->active) && !(d->stats.shared_pending & BIT(i)) &&
            now - atomic_load(&e->last) >= COOL_MS) retire(d, i, 0);
    }
    for (uint64_t m = d->occupied; m; m &= m - 1) {
        xb_conn *to = d->stations[__builtin_ctzll(m)];
        batch *q = to->inbox;
        if (!q || to->shared || to->incoming) continue;
        if (!atomic_load(&q->used)) for (unsigned i = 0; i < 64; ++i) {
            free(q->entries[i].copy);
            q->entries[i].copy = NULL;
            q->entries[i].capacity = 0;
        }
    }
    pthread_rwlock_unlock(&d->routes);
}

int xb_hot_inflight(const xb_conn *c) {
    domain *d = c->broker->hot;
    if (!d) return 0;
    pthread_rwlock_rdlock(&d->routes);
    int active = c->inbox && atomic_load(&c->inbox->live);
    pthread_rwlock_unlock(&d->routes);
    return active;
}

int xbus_broker_set_hot_enabled(xbus_broker *b, int enabled) {
    if (!b) return XBUS_ERR_INVALID_ARG;
    domain *d = b->hot;
    if (!d) return XBUS_ERR_UNAVAILABLE;
    pthread_rwlock_wrlock(&d->routes);
    d->enabled = !!enabled;
    pthread_rwlock_unlock(&d->routes);
    return XBUS_OK;
}

unsigned xb_hot_pending(const xbus_broker *b) {
    domain *d = b->hot;
    if (!d) return 0;
    unsigned n = 0;
    for (unsigned i = 0; i < ROUTES; ++i) n += atomic_load(&d->edges[i].active);
    return n;
}

int xbus_broker_hot_stats(const xbus_broker *b, xbus_hot_stats *out) {
    if (!b || !out) return XBUS_ERR_INVALID_ARG;
    domain *d = b->hot;
    *out = (xbus_hot_stats){0};
    if (!d) return XBUS_OK;
    pthread_rwlock_rdlock(&d->routes);
    *out = d->stats;
    out->enabled = d->enabled;
    out->hits = atomic_load(&d->hits);
    out->samples = atomic_load(&d->samples);
    out->fallbacks = atomic_load(&d->fallbacks);
    out->timeouts = atomic_load(&d->timeouts);
    out->pipeline_hits = atomic_load(&d->pipeline_hits);
    out->pipeline_pending = atomic_load(&d->pipeline_pending);
    out->shared_hits = atomic_load(&d->shared_hits);
    out->shared_replies = atomic_load(&d->shared_replies);
    out->shared_fallbacks = atomic_load(&d->shared_fallbacks);
    out->ring_pending = atomic_load(&d->ring_pending);
    out->ring_wakes = atomic_load(&d->wakes);
    out->pipeline_rejected = atomic_load(&d->rejected);
    out->modules = d->occupied;
    out->ready = d->ready;
    out->routes = d->promoted;
    for (uint64_t m = d->promoted; m; m &= m - 1) {
        unsigned i = __builtin_ctzll(m);
        if (d->edges[i].to->shared) {
            if (atomic_load(&d->edges[i].active)) out->shared_pending |= BIT(i);
        } else if (atomic_load(&d->edges[i].sync)) out->pending |= BIT(i);
    }
    for (uint64_t m = d->occupied; m; m &= m - 1) {
        batch *q = d->stations[__builtin_ctzll(m)]->inbox;
        if (!q) continue;
        out->pipeline_bytes += sizeof(*q);
        for (unsigned i = 0; i < 64; ++i) out->bytes += q->entries[i].capacity;
    }
    pthread_rwlock_unlock(&d->routes);
    return XBUS_OK;
}
int xbus_broker_hot_station(const xbus_broker *b, const char *name, xbus_hot_station *out) {
    if (!b || !name || !out) return XBUS_ERR_INVALID_ARG;
    domain *d = b->hot;
    *out = (xbus_hot_station){0};
    if (!d) return XBUS_ERR_NO_TARGET;
    pthread_rwlock_rdlock(&d->routes);
    for (uint64_t mask = d->occupied; mask; mask &= mask - 1) {
        unsigned i = __builtin_ctzll(mask);
        xb_conn *ch = d->stations[i];
        if (strcmp(ch->name, name)) continue;
        out->mid = ch->mid;
        out->slot = i;
        out->incoming_routes = ch->incoming;
        out->outgoing_routes = ch->downstream;
        for (uint64_t m = ch->incoming; m; m &= m - 1) {
            xb_conn *src = d->edges[__builtin_ctzll(m)].origin;
            if (src) out->upstream |= BIT(src->hot_slot);
        }
        for (uint64_t m = ch->downstream; m; m &= m - 1)
            out->downstream |= BIT(d->edges[__builtin_ctzll(m)].to->hot_slot);
        break;
    }
    pthread_rwlock_unlock(&d->routes);
    return out->mid ? XBUS_OK : XBUS_ERR_NO_TARGET;
}

/* 外层 active_ops 覆盖查找、冷绑定和取槽全过程。close 必须等该引用归还才释放 domain。 */
void xb_hot_pool_borrow(xbus_channel *ch, const xb_json_query *query) {
    domain *d = ch->hot;
    /* 关闭预填后，借槽不进冷绑定路径。重新启用由下一次借槽观察到。 */
    if (!d || !atomic_load(&d->enabled) || !atomic_load(&d->json_budget)) return;
    const char *name = query->name;
    const void *plan = query->plan;
    xb_json_pool *current = atomic_load(&d->json_pool);
    if (current && current->lookup(current->state, name, plan, query->out)) return;
    xb_json_pool *result = NULL;
    pthread_rwlock_wrlock(&d->routes);
    if (!d->broker || !ch->local_conn || !d->enabled || !d->json_budget) goto done;
    for (uint64_t mask = d->ready & d->names[name_bucket(name)]; mask; mask &= mask - 1) {
        unsigned i = __builtin_ctzll(mask);
        xb_conn *target = d->stations[i];
        if (!target || strcmp(target->name, name)) continue;
        xb_json_pool *pool = atomic_load(&d->json_pool);
        if (!pool) {
            pool = query->create();
            if (!pool) break;
            atomic_store(&d->json_pool, pool);
        }
        if (pool->bind(pool->state, i, target->mid, name, plan, d->json_budget)) result = pool;
        break;
    }
done:
    pthread_rwlock_unlock(&d->routes);
    if (result) result->lookup(result->state, name, plan, query->out);
}

int xbus_broker_set_json_cache_slots(xbus_broker *b, size_t slots) {
    if (!b || !b->hot) return XBUS_ERR_INVALID_ARG;
    domain *d = b->hot;
    pthread_rwlock_wrlock(&d->routes);
    xb_json_pool *pool = atomic_load(&d->json_pool);
    int ok = !pool || pool->update(pool->state, slots, xb_now_ms(), 1);
    if (ok) d->json_budget = slots;
    pthread_rwlock_unlock(&d->routes);
    return ok ? XBUS_OK : XBUS_ERR_UNAVAILABLE;
}

int xbus_broker_json_cache_stats(const xbus_broker *b, const char *name, xbus_json_cache_stats *out) {
    if (!b || !name || !out) return XBUS_ERR_INVALID_ARG;
    *out = (xbus_json_cache_stats){0};
    domain *d = b->hot;
    if (!d) return XBUS_ERR_NO_TARGET;
    pthread_rwlock_rdlock(&d->routes);
    out->budget = d->json_budget;
    for (uint64_t m = d->occupied & d->names[name_bucket(name)]; m; m &= m - 1) {
        unsigned i = __builtin_ctzll(m);
        xb_conn *target = d->stations[i];
        if (!target || strcmp(target->name, name)) continue;
        out->mid = target->mid;
        out->slot = i;
        xb_json_pool *pool = atomic_load(&d->json_pool);
        if (pool) pool->stats(pool->state, i, out);
        break;
    }
    pthread_rwlock_unlock(&d->routes);
    return out->mid ? XBUS_OK : XBUS_ERR_NO_TARGET;
}

/* 同一次读取使用同一代区间。JSON 编码留在锁外。 */
size_t xb_cache_snapshot(const xbus_broker *b, xbus_json_cache_stats *rows, size_t cap, size_t *budget) {
    if (!budget) return 0;
    *budget = 0;
    if (!b) return 0;
    domain *d = b->hot;
    size_t count = 0;
    if (!d) return 0;
    pthread_rwlock_rdlock(&d->routes);
    xb_json_pool *pool = atomic_load(&d->json_pool);
    *budget = d->json_budget;
    if (pool && rows) for (uint64_t m = d->ready; m && count < cap; m &= m - 1) {
        unsigned i = __builtin_ctzll(m);
        xbus_json_cache_stats row = {.mid = d->stations[i]->mid, .slot = i, .budget = d->json_budget};
        pool->stats(pool->state, i, &row);
        if (row.templates) rows[count++] = row;
    }
    pthread_rwlock_unlock(&d->routes);
    return count;
}
