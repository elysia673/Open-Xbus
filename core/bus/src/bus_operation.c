/* 模块侧 operation_id 去重。每个模块自行淘汰已完成项，跨模块只共享字节预算。 */
#include "bus_internal.h"

#include <stdlib.h>
#include <string.h>

typedef struct xb_operation_entry {
    struct xb_operation_entry *next, *bucket_next, *active_next;
    uint32_t hash;
    char *source, *op, *id, *payload, *result;
    uint64_t req_id;
    size_t bytes;
    int error_code;
    int completed;
    long long completed_at;
} xb_operation_entry;

static atomic_size_t global_bytes;
static atomic_uint_fast64_t lookups, hits, evictions, rejected;

xb_operation_stats xb_operation_stats_get(void) {
    /* 先取命中数，避免并发查询令采样的命中率超过 1。 */
    const uint64_t replayed = atomic_load(&hits);
    return (xb_operation_stats){atomic_load(&lookups), replayed,
        atomic_load(&evictions), atomic_load(&rejected), atomic_load(&global_bytes)};
}

static int reserve_global(size_t bytes) {
    size_t used = atomic_load(&global_bytes);
    do {
        if (bytes > XB_OPERATION_DEDUP_GLOBAL_BYTES - used) return 0;
    } while (!atomic_compare_exchange_weak(&global_bytes, &used, used + bytes));
    return 1;
}

/* 按来源、操作、业务 ID 分桶。命中后仍比较完整键，碰撞不影响去重语义。 */
static uint32_t operation_hash(const char *source, const char *op, const char *id) {
    uint32_t hash = 2166136261u;
    const char *parts[] = {source, op, id};
    for (int i = 0; i < 3; ++i) {
        const unsigned char *p = (const unsigned char *)parts[i];
        do { hash = (hash ^ *p) * 16777619u; } while (*p++);
    }
    return hash;
}

static void unlink_active(xb_operation_cache *cache, xb_operation_entry *e) {
    xb_operation_entry **link = &cache->active;
    while (*link != e) link = &(*link)->active_next;
    *link = e->active_next;
    --cache->in_flight;
}

static void remove_entry(xb_operation_cache *cache, xb_operation_entry **link,
                         xb_operation_entry *prev, int release_bytes) {
    xb_operation_entry *entry = *link;
    *link = entry->next;
    if (cache->tail == entry) cache->tail = prev;
    --cache->count;
    xb_operation_entry **bucket = &cache->buckets[entry->hash % XB_OPERATION_BUCKETS];
    while (*bucket != entry) bucket = &(*bucket)->bucket_next;
    *bucket = entry->bucket_next;
    if (!entry->completed) unlink_active(cache, entry);
    cache->bytes -= entry->bytes;
    if (release_bytes) atomic_fetch_sub(&global_bytes, entry->bytes);
    free(entry->result);
    free(entry);
}

/* 只有 channel 关闭且所有 worker / 写操作退出后才调用。 */
void xb_operation_clear(xb_operation_cache *cache) {
    while (cache->head) remove_entry(cache, &cache->head, NULL, 1);
    free(cache->buckets);
    cache->buckets = NULL;
}

/* 链表按请求先后排列。淘汰已完成项时，预留的新预算已包含被回收的字节。 */
static void trim_locked(xb_operation_cache *cache, long long now, size_t reclaim) {
    xb_operation_entry **link = &cache->head;
    xb_operation_entry *prev = NULL;
    const int expire = reclaim == 0;
    /* 延迟回复可能乱序完成。容量淘汰后下界可能偏早，最多多扫一次，
     * 不能据此跳过预算回收，也不能把链表头当作最早完成项。 */
    if (expire && (cache->count == cache->in_flight ||
                   now - cache->oldest_completed_at < XB_OPERATION_DEDUP_TTL_MS))
        return;
    const xb_operation_entry *oldest = NULL;
    while (*link) {
        xb_operation_entry *entry = *link;
        if (entry->completed && (!expire || now - entry->completed_at >= XB_OPERATION_DEDUP_TTL_MS)) {
            if (!expire) {
                reclaim -= entry->bytes;
                atomic_fetch_add(&evictions, 1);
            }
            remove_entry(cache, link, prev, expire);
            if (!expire && !reclaim) break;
        } else {
            if (expire && entry->completed && (!oldest || entry->completed_at < oldest->completed_at))
                oldest = entry;
            prev = entry;
            link = &entry->next;
        }
    }
    if (expire) cache->oldest_completed_at = oldest ? oldest->completed_at : 0;
}

void xb_operation_expire(xb_operation_cache *cache, long long now) {
    pthread_mutex_lock(&cache->mu);
    trim_locked(cache, now, 0);
    pthread_mutex_unlock(&cache->mu);
}

static int make_room(xb_operation_cache *cache, size_t bytes, int new_entry) {
    if (bytes > XB_OPERATION_DEDUP_MAX_BYTES || bytes > XB_OPERATION_DEDUP_GLOBAL_BYTES)
        return 0;
    /* 持有本连接锁，两次扫描看到同一组完成项。仅预留差额，避免先淘汰再拒绝。 */
    size_t count = cache->count, reclaim = 0;
    xb_operation_entry *e = cache->head;
    while ((new_entry && count >= XB_OPERATION_DEDUP_CAPACITY) ||
           bytes > XB_OPERATION_DEDUP_MAX_BYTES - (cache->bytes - reclaim)) {
        while (e && !e->completed) e = e->next;
        if (!e) return 0;
        reclaim += e->bytes;
        --count;
        e = e->next;
    }
    if (bytes > reclaim && !reserve_global(bytes - reclaim)) return 0;
    if (reclaim) trim_locked(cache, 0, reclaim);
    if (reclaim > bytes) atomic_fetch_sub(&global_bytes, reclaim - bytes);
    return 1;
}

static char *copy_field(char **cursor, const char *text) {
    char *start = *cursor;
    size_t length = strlen(text) + 1;
    memcpy(start, text, length);
    *cursor += length;
    return start;
}

int xb_operation_prepare(xb_operation_cache *cache, const xbus_message *in, xbus_message *cached) {
    if (in->kind != XBUS_REQUEST || !in->operation_id) return 0;
    const char *source = in->operation_source ? in->operation_source : (in->src ? in->src : "");
    const char *op = in->op ? in->op : "";
    const char *payload = in->body ? in->body : "";
    pthread_mutex_lock(&cache->mu);
    atomic_fetch_add(&lookups, 1);
    trim_locked(cache, xb_now_ms(), 0);
    if (!cache->buckets) {
        cache->buckets = calloc(XB_OPERATION_BUCKETS, sizeof(*cache->buckets));
        if (!cache->buckets) {
            cached->error_code = XBUS_ERR_INTERNAL;
            goto handled;
        }
    }
    uint32_t hash = operation_hash(source, op, in->operation_id);
    xb_operation_entry **bucket = &cache->buckets[hash % XB_OPERATION_BUCKETS];
    for (xb_operation_entry *e = *bucket; e; e = e->bucket_next) {
        if (e->hash != hash || strcmp(e->id, in->operation_id) || strcmp(e->source, source) || strcmp(e->op, op))
            continue;
        if (strcmp(e->payload, payload)) cached->error_code = XBUS_ERR_OPERATION_CONFLICT;
        else if (!e->completed) cached->error_code = XBUS_ERR_OPERATION_IN_PROGRESS;
        else {
            atomic_fetch_add(&hits, 1);
            cached->error_code = e->error_code;
            if (e->result && !(cached->body = strdup(e->result)))
                cached->error_code = XBUS_ERR_INTERNAL;
        }
        goto handled;
    }

    /* 拼装的正文可能比整个去重缓存更大。分配副本前先检查硬上限。 */
    const size_t size = sizeof(xb_operation_entry) + strlen(source) + strlen(op) +
                        strlen(in->operation_id) + strlen(payload) + 4;
    const size_t charge = size + XBUS_MAX_MESSAGE;
    if (charge > XB_OPERATION_DEDUP_MAX_BYTES || charge > XB_OPERATION_DEDUP_GLOBAL_BYTES) {
        atomic_fetch_add(&rejected, 1);
        cached->error_code = XBUS_ERR_UNAVAILABLE;
        goto handled;
    }
    xb_operation_entry *entry = calloc(1, size);
    if (!entry) {
        cached->error_code = XBUS_ERR_INTERNAL;
        goto handled;
    }
    if (!make_room(cache, charge, 1)) {
        free(entry);
        atomic_fetch_add(&rejected, 1);
        cached->error_code = XBUS_ERR_UNAVAILABLE;
        goto handled;
    }
    char *cursor = (char *)(entry + 1);
    entry->source = copy_field(&cursor, source);
    entry->op = copy_field(&cursor, op);
    entry->id = copy_field(&cursor, in->operation_id);
    entry->payload = copy_field(&cursor, payload);
    entry->req_id = in->req_id;
    entry->bytes = charge;
    entry->hash = hash;
    entry->bucket_next = *bucket;
    *bucket = entry;
    entry->active_next = cache->active;
    cache->active = entry;
    if (cache->tail) cache->tail->next = entry;
    else cache->head = entry;
    cache->tail = entry;
    ++cache->count;
    ++cache->in_flight;
    cache->bytes += charge;
    pthread_mutex_unlock(&cache->mu);
    return 0;

handled:
    cached->kind = XBUS_REPLY;
    cached->req_id = in->req_id;
    pthread_mutex_unlock(&cache->mu);
    return 1;
}

/* 只用于尚未进入 handler 的请求，不能取消已经产生副作用的在途项。 */
void xb_operation_cancel(xb_operation_cache *cache, uint64_t req_id) {
    pthread_mutex_lock(&cache->mu);
    xb_operation_entry *prev = NULL;
    for (xb_operation_entry **link = &cache->head; *link; link = &(*link)->next) {
        if ((*link)->req_id == req_id && !(*link)->completed) {
            remove_entry(cache, link, prev, 1);
            break;
        }
        prev = *link;
    }
    pthread_mutex_unlock(&cache->mu);
}

void xb_operation_complete(xb_operation_cache *cache, const xbus_message *reply) {
    pthread_mutex_lock(&cache->mu);
    if (!cache->in_flight) {
        pthread_mutex_unlock(&cache->mu);
        return;
    }
    for (xb_operation_entry *e = cache->active; e; e = e->active_next) {
        if (e->req_id != reply->req_id) continue;
        e->error_code = reply->error_code;
        size_t used = 0, reserved = XBUS_MAX_MESSAGE;
        if (reply->body) {
            const size_t n = strlen(reply->body) + 1;
            /* 自动分块的回复可大于预留的一帧。只申请差额，容量不足时保留去重键。 */
            if (n > reserved && !make_room(cache, n - reserved, 0)) {
                e->error_code = XBUS_ERR_TOO_LARGE;
            } else {
                if (n > reserved) {
                    e->bytes += n - reserved;
                    cache->bytes += n - reserved;
                    reserved = n;
                }
                if (!(e->result = strdup(reply->body))) e->error_code = XBUS_ERR_INTERNAL;
                else used = n;
            }
        }
        const size_t unused = reserved - used;
        e->bytes -= unused;
        cache->bytes -= unused;
        atomic_fetch_sub(&global_bytes, unused);
        e->completed = 1;
        e->completed_at = xb_now_ms();
        /* 完成时间在同一把锁下取自单调时钟，新完成项不会早于之前的完成项。 */
        if (cache->count == cache->in_flight) cache->oldest_completed_at = e->completed_at;
        unlink_active(cache, e);
        break;
    }
    pthread_mutex_unlock(&cache->mu);
}
