#include "../bus_internal.h"
#include "../bus_trace_internal.h"
#include <xiya/json/writer.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

typedef struct {
    unsigned count;
    xbus_scheduler scheduler;
    uint64_t pressure_on, pressure_off, pressure_rejected;
    struct {
        unsigned pending, capacity, conns;
        xb_shard_stats stats;
    } rows[XBUS_BROKER_MAX_REACTORS];
} kernel_snapshot;

static int snapshot_stats(const xbus_broker *, xbus_broker_stats *, kernel_snapshot *);

static uint64_t percentile(const uint64_t *buckets, uint64_t n, unsigned pct) {
    if (!n) return 0;
    uint64_t rank = (n / 100) * pct + ((n % 100) * pct + 99) / 100;
    for (unsigned i = 0; i < XB_LATENCY_BUCKETS; ++i) {
        if (rank <= buckets[i]) return UINT64_C(1) << i;
        rank -= buckets[i];
    }
    return 0;
}

/* 在恢复分片后汇总直方图并编码。 */
static void add_kernel_stats(const kernel_snapshot *s, cJSON *data) {
    cJSON *obj = cJSON_AddObjectToObject(data, "kernel");
    if (!obj) return;
    cJSON_AddStringToObject(obj, "scheduler",
        s->scheduler == XBUS_LEAST_CONNECTIONS ? "least_connections" : "round_robin");
    cJSON_AddNumberToObject(obj, "queue_budget_bytes", XB_OUT_GLOBAL_MAX_BYTES);
    cJSON_AddNumberToObject(obj, "pressure_on", (double)s->pressure_on);
    cJSON_AddNumberToObject(obj, "pressure_off", (double)s->pressure_off);
    cJSON_AddNumberToObject(obj, "pressure_rejected", (double)s->pressure_rejected);
    cJSON_AddNumberToObject(obj, "slot_bytes", sizeof(xb_pending));
    cJSON *rows = cJSON_AddArrayToObject(obj, "reactors");
    if (!rows) return;
    uint64_t buckets[XB_LATENCY_BUCKETS] = {0}, n = 0;
    for (unsigned i = 0; i < s->count; ++i) {
        const xb_shard_stats *v = &s->rows[i].stats;
        cJSON *row = cJSON_CreateObject();
        if (!row || !cJSON_AddItemToArray(rows, row)) { cJSON_Delete(row); return; }
        cJSON_AddNumberToObject(row, "index", i);
        cJSON_AddNumberToObject(row, "connections", s->rows[i].conns);
        cJSON_AddNumberToObject(row, "pending", s->rows[i].pending);
        cJSON_AddNumberToObject(row, "capacity", s->rows[i].capacity);
        cJSON_AddNumberToObject(row, "issued", (double)v->issued);
        cJSON_AddNumberToObject(row, "expired", (double)v->expired);
        cJSON_AddNumberToObject(row, "cancelled", (double)v->cancelled);
        cJSON_AddNumberToObject(row, "disconnected", (double)v->disconnected);
        cJSON_AddNumberToObject(row, "rejected", (double)v->rejected);
        cJSON_AddNumberToObject(row, "rate_rejected", (double)v->rate_rejected);
        cJSON_AddNumberToObject(row, "caller_rejected", (double)v->caller_rejected);
        cJSON_AddNumberToObject(row, "module_rejected", (double)v->module_rejected);
        cJSON_AddNumberToObject(row, "queue_expired", (double)v->queue_expired);
        cJSON_AddNumberToObject(row, "cross_replies", (double)v->cross_replies);
        for (unsigned j = 0; j < XB_LATENCY_BUCKETS; ++j) {
            buckets[j] += v->latency[j];
            n += v->latency[j];
        }
    }
    cJSON_AddNumberToObject(obj, "samples", (double)n);
    cJSON_AddNumberToObject(obj, "p50_us", (double)percentile(buckets, n, 50));
    cJSON_AddNumberToObject(obj, "p95_us", (double)percentile(buckets, n, 95));
    cJSON_AddNumberToObject(obj, "p99_us", (double)percentile(buckets, n, 99));
}

static void add_cache_stats(xbus_broker *b, cJSON *routing) {
    xbus_json_cache_stats rows[XB_MODULES_MAX];
    size_t budget = 0, count = xb_cache_snapshot(b, rows, sizeof rows / sizeof rows[0], &budget);
    cJSON *pool = cJSON_AddObjectToObject(routing, "json_cache");
    if (!pool) return;
    cJSON_AddNumberToObject(pool, "budget", (double)budget);
    cJSON_AddNumberToObject(pool, "generation", count ? (double)rows[0].generation : 0);
    cJSON *items = cJSON_AddArrayToObject(pool, "modules");
    if (!items) return;
    for (size_t i = 0; i < count; ++i) {
        const xbus_json_cache_stats *v = &rows[i];
        cJSON *item = cJSON_CreateObject();
        if (!item) break;
        if (!cJSON_AddItemToArray(items, item)) { cJSON_Delete(item); break; }
        cJSON_AddNumberToObject(item, "mid", v->mid);
        cJSON_AddNumberToObject(item, "slot", v->slot);
        cJSON_AddNumberToObject(item, "begin", (double)v->begin);
        cJSON_AddNumberToObject(item, "end", (double)v->end);
        cJSON_AddNumberToObject(item, "templates", (double)v->templates);
        cJSON_AddNumberToObject(item, "prepared", (double)v->prepared);
        cJSON_AddNumberToObject(item, "busy", (double)v->busy);
        cJSON_AddNumberToObject(item, "heat", v->heat);
        cJSON_AddNumberToObject(item, "uses", (double)v->uses);
        cJSON_AddNumberToObject(item, "hits", (double)v->hits);
        cJSON_AddNumberToObject(item, "misses", (double)v->misses);
    }
}

static void add_route_stats(xbus_broker *b, cJSON *data) {
    xbus_hot_stats s;
    if (xbus_broker_hot_stats(b, &s) != XBUS_OK) return;
    cJSON *r = cJSON_AddObjectToObject(data, "routing");
    if (!r) return;
    cJSON_AddBoolToObject(r, "direct", s.enabled);
    add_cache_stats(b, r);
    cJSON_AddNumberToObject(r, "routes", __builtin_popcountll(s.routes));
    cJSON_AddNumberToObject(r, "sync_hits", (double)s.hits);
    cJSON_AddNumberToObject(r, "sync_fallbacks", (double)s.fallbacks);
    cJSON_AddNumberToObject(r, "sync_timeouts", (double)s.timeouts);
    cJSON_AddNumberToObject(r, "buffer_bytes", (double)s.bytes);
    cJSON_AddNumberToObject(r, "pipeline_bytes", (double)s.pipeline_bytes);
    cJSON_AddNumberToObject(r, "pipeline_hits", (double)s.pipeline_hits);
    cJSON_AddNumberToObject(r, "pipeline_pending", (double)s.pipeline_pending);
    cJSON_AddNumberToObject(r, "pipeline_rejected", (double)s.pipeline_rejected);
    cJSON_AddNumberToObject(r, "shared_bytes", (double)s.shared_bytes);
    cJSON_AddNumberToObject(r, "shared_hits", (double)s.shared_hits);
    cJSON_AddNumberToObject(r, "shared_replies", (double)s.shared_replies);
    cJSON_AddNumberToObject(r, "shared_fallbacks", (double)s.shared_fallbacks);
    cJSON_AddNumberToObject(r, "ring_pending", (double)s.ring_pending);
    cJSON_AddNumberToObject(r, "ring_wakes", (double)s.ring_wakes);
}

/* 注册表变更事件推送 (调用方已持 b->lock)。锁序 b->lock -> qlock。
 * 推送是 broker 主动 NOTIFY, op 同样落在固定 verb 集内: subscribe (订阅事件)。 */
void xb_watch_emit_locked(xbus_broker *b, const char *event, const xb_conn *mod) {
    cJSON *body = cJSON_CreateObject();
    char *text = NULL;
    xbus_message m;
    int i;
    b->watch_gen++;
    if (body != NULL) {
        cJSON_AddStringToObject(body, "event", event);
        cJSON_AddStringToObject(body, "name", mod->name);
        cJSON_AddNumberToObject(body, "mid", (double)mod->mid);
        cJSON_AddNumberToObject(body, "verbs", (double)mod->verbs);
        cJSON_AddNumberToObject(body, "gen", (double)b->watch_gen);
        text = cJSON_PrintUnformatted(body);
    }
    xbus_message_init(&m);
    m.kind = XBUS_NOTIFY;
    m.op = "subscribe";
    m.body = text;
    if (text != NULL) {
        for (i = 0; i < b->connections.count; ++i) {
            xb_conn *w = b->connections.entries[i];
            if (w->watching && w->opened) {
                if (xb_conn_send_message(w, &m) != XBUS_OK)
                    atomic_fetch_add_explicit(&xb_local_stats(b)->notify_drops, 1, memory_order_relaxed);
            }
        }
    }
    free(text);
    cJSON_Delete(body);
}

struct xb_protocol_meter {
    struct xb_protocol_meter *next;
    char name[25];
    atomic_uint_fast64_t requests, failed, timed_out, stream_opens, queued, rejected;
};

xb_protocol_meter *xb_meter_create(const char *name) {
    xb_protocol_meter *m = calloc(1, sizeof(*m));
    if (!m) return NULL;
    snprintf(m->name, sizeof(m->name), "%s", name);
    atomic_init(&m->requests, 0);
    atomic_init(&m->failed, 0);
    atomic_init(&m->timed_out, 0);
    atomic_init(&m->stream_opens, 0);
    atomic_init(&m->queued, 0);
    atomic_init(&m->rejected, 0);
    return m;
}

void xb_meter_attach(xbus_broker *b, xb_protocol_meter *meter) {
    pthread_mutex_lock(&b->access_health_lock);
    meter->next = b->access_meters;
    b->access_meters = meter;
    pthread_mutex_unlock(&b->access_health_lock);
}

void xb_meter_free(xb_protocol_meter *m) { free(m); }

void xb_meter_record(xb_protocol_meter *m, int code, int stream) {
    atomic_fetch_add_explicit(&m->requests, 1, memory_order_relaxed);
    if (code) atomic_fetch_add_explicit(&m->failed, 1, memory_order_relaxed);
    if (code == XBUS_ERR_TIMEOUT) atomic_fetch_add_explicit(&m->timed_out, 1, memory_order_relaxed);
    if (stream) atomic_fetch_add_explicit(&m->stream_opens, 1, memory_order_relaxed);
}

void xb_meter_queue(xb_protocol_meter *m, uint64_t depth, uint64_t rejected) {
    atomic_store_explicit(&m->queued, depth, memory_order_relaxed);
    atomic_store_explicit(&m->rejected, rejected, memory_order_relaxed);
}

xb_protocol_stats xb_meter_snapshot(const xb_protocol_meter *m) {
    return (xb_protocol_stats){
        atomic_load(&m->requests), atomic_load(&m->failed), atomic_load(&m->timed_out),
        atomic_load(&m->stream_opens), atomic_load(&m->queued), atomic_load(&m->rejected)
    };
}

static void add_access_health(xbus_broker *b, cJSON *data) {
    cJSON *protocols = cJSON_AddObjectToObject(data, "access");
    if (!protocols) return;
    pthread_mutex_lock(&b->access_health_lock);
    for (const xb_protocol_meter *m = b->access_meters; m; m = m->next) {
        cJSON *row = cJSON_AddObjectToObject(protocols, m->name);
        if (!row) break;
        const xb_protocol_stats s = xb_meter_snapshot(m);
        cJSON_AddNumberToObject(row, "requests", (double)s.requests);
        cJSON_AddNumberToObject(row, "failed", (double)s.failed);
        cJSON_AddNumberToObject(row, "timed_out", (double)s.timed_out);
        cJSON_AddNumberToObject(row, "stream_opens", (double)s.stream_opens);
        cJSON_AddNumberToObject(row, "queued", (double)s.queued);
        cJSON_AddNumberToObject(row, "rejected", (double)s.rejected);
    }
    pthread_mutex_unlock(&b->access_health_lock);
}

void xb_publish_http_health(xbus_broker *b, const void *owner, const xb_http_health *snapshot) {
    pthread_mutex_lock(&b->access_health_lock);
    if (atomic_load(&b->access_ctx) == owner) b->http_health = *snapshot;
    pthread_mutex_unlock(&b->access_health_lock);
}

static void add_http_health(xbus_broker *b, cJSON *data) {
    pthread_mutex_lock(&b->access_health_lock);
    const xb_http_health h = b->http_health;
    pthread_mutex_unlock(&b->access_health_lock);
    if (!h.workers || atomic_load(&b->http_fd) < 0) {
        cJSON_AddNullToObject(data, "http");
        return;
    }
    cJSON *http = cJSON_AddObjectToObject(data, "http");
    if (!http) return;
#define HTTP_METRIC(field) cJSON_AddNumberToObject(http, #field, (double)h.field)
    HTTP_METRIC(workers);
    HTTP_METRIC(busy_workers);
    HTTP_METRIC(stream_workers);
    HTTP_METRIC(queued);
    HTTP_METRIC(max_queued);
    HTTP_METRIC(queue_peak);
    HTTP_METRIC(queue_rejected);
    HTTP_METRIC(subscriptions);
    HTTP_METRIC(max_subscriptions);
    HTTP_METRIC(subscriptions_rejected);
    HTTP_METRIC(transfers);
    HTTP_METRIC(max_transfers);
    HTTP_METRIC(transfers_rejected);
    HTTP_METRIC(stream_dispatch_failures);
    HTTP_METRIC(stream_open_failures);
    HTTP_METRIC(served);
#undef HTTP_METRIC
}

typedef enum {
    QUERY_LIST, QUERY_MODULE, QUERY_INVALID, QUERY_STATS, QUERY_SUBSCRIBE,
    QUERY_UNSUBSCRIBE, QUERY_HEALTH, QUERY_UNSUPPORTED
} xb_query_kind;

/* 只在 read 时解析正文。进入注册临界区前把所需名称复制出来并释放 JSON。 */
static xb_query_kind parse_query(const xbus_message *msg, char name[XB_NAME_MAX + 1]) {
    const char *op = msg->op ? msg->op : "";
    if (!strcmp(op, "list")) return QUERY_LIST;
    if (!strcmp(op, "subscribe")) return QUERY_SUBSCRIBE;
    if (!strcmp(op, "unsubscribe")) return QUERY_UNSUBSCRIBE;
    if (strcmp(op, "read")) return QUERY_UNSUPPORTED;
    if (!msg->body) return QUERY_INVALID;

    cJSON *root = xb_json_parse(msg->body);
    xb_query_kind kind = QUERY_INVALID;
    const cJSON *target = cJSON_IsObject(root) ? cJSON_GetObjectItemCaseSensitive(root, "target") : NULL;
    if (cJSON_IsString(target)) {
        if (!strcmp(target->valuestring, "stats")) kind = QUERY_STATS;
        else if (!strcmp(target->valuestring, "health")) kind = QUERY_HEALTH;
        else if (!strcmp(target->valuestring, "module")) {
            const cJSON *item = cJSON_GetObjectItemCaseSensitive(root, "name");
            if (cJSON_IsString(item) && xb_module_name_ok(item->valuestring)) {
                xb_copy_name(name, item->valuestring);
                kind = QUERY_MODULE;
            }
        }
    }
    cJSON_Delete(root);
    return kind;
}

/* 保留模块 "bus": broker 自答内省查询, 让数值寻址对普通客户端可发现。
 * op 值域封闭到固定 verb 集, 业务对象由 body.target 指定:
 *   read {"target":"module","name":X} -> {"mid":M,"verbs":V,"ops":[...],"proxy":B,"contract":C?,"auth_identity":S?}
 *   read {"target":"stats"}           -> xbus_broker_stats 的 JSON 形式 (conns/modules/pending/...)
 *   list                               -> {"modules":[{"name":..,"mid":..,"proxy":..,"has_contract":true?,"auth_identity":S?}, ...]}
 *   subscribe                          -> {"gen":G,"modules":[{name,mid,ready},...]}, 并订阅注册表变更
 *   unsubscribe                        -> {} 退订
 * 其它 verb -> NOT_SUPPORTED; read 的 target 缺失/未知 -> INVALID_ARG。
 * 同步回 REPLY (req_id 原样), 不进 pending / 不分配 gid。 */
/* 内省是同步自答: body 在锁外 parse, 普通查询锁内只拷快照, 组 JSON / print / 回包
 * 均在锁外。subscribe 是唯一例外: 快照回复必须在 b->lock 内入队, 才能保证它先于
 * watching 开放后产生的并发事件。 */
void xb_observe_bus(xbus_broker *b, xb_conn *c, const xbus_message *msg) {
    char snap_ops[XB_OPS_MAX][XB_NAME_MAX + 1];
    char snap_contract[XBUS_CONTRACT_MAX + 1];
    char snap_mods[XB_MODULES_MAX][XB_NAME_MAX + 1];
    char snap_identities[XB_MODULES_MAX][XBUS_MQTT_IDENTITY_MAX + 1];
    uint64_t snap_mids[XB_MODULES_MAX];
    uint32_t snap_mod_verbs[XB_MODULES_MAX];
    int snap_proxy[XB_MODULES_MAX];
    int snap_contract_present[XB_MODULES_MAX];
    char want[XB_NAME_MAX + 1];
    uint64_t snap_mid = 0;
    uint64_t snap_gen = 0;
    int snap_ready[XB_MODULES_MAX];
    uint32_t snap_verbs = 0;
    int snap_n = 0;
    int snap_mod_n = 0;
    int found = 0;
    cJSON *data = NULL;
    cJSON *arr;
    xbus_message rep;
    char *text = NULL;
    int code = 0;
    int i;

    want[0] = '\0';
    snap_contract[0] = '\0';
    snap_identities[0][0] = '\0';
    const xb_query_kind mode = parse_query(msg, want);

    pthread_mutex_lock(&b->lock);
    if (mode == QUERY_MODULE) {
        xb_conn *t = xb_modules_find(&b->modules, want);
        if (t != NULL) {
            found = 1;
            snap_mid = t->mid;
            snap_proxy[0] = t->no_watch;
            snap_verbs = t->verbs;
            snap_n = t->op_count;
            for (i = 0; i < snap_n; ++i) memcpy(snap_ops[i], t->ops[i], XB_NAME_MAX + 1);
            if (t->contract_json != NULL)
                snprintf(snap_contract, sizeof(snap_contract), "%s", t->contract_json);
            snprintf(snap_identities[0], sizeof(snap_identities[0]), "%s", t->auth_identity);
        }
    } else if (mode == QUERY_LIST) {
        snap_mod_n = b->modules.count;
        for (i = 0; i < snap_mod_n; ++i) {
            memcpy(snap_mods[i], b->modules.entries[i]->name, XB_NAME_MAX + 1);
            snap_mids[i] = b->modules.entries[i]->mid;
            snap_mod_verbs[i] = b->modules.entries[i]->verbs;
            snap_proxy[i] = b->modules.entries[i]->no_watch;
            snap_contract_present[i] = b->modules.entries[i]->contract_json != NULL;
            snprintf(snap_identities[i], sizeof(snap_identities[i]), "%s",
                     b->modules.entries[i]->auth_identity);
        }
    } else if (mode == QUERY_UNSUBSCRIBE) {
        c->watching = 0;
    } else if (mode == QUERY_SUBSCRIBE) {
        c->watching = 1;
        snap_gen = b->watch_gen;
        snap_mod_n = b->modules.count;
        for (i = 0; i < snap_mod_n; ++i) {
            memcpy(snap_mods[i], b->modules.entries[i]->name, XB_NAME_MAX + 1);
            snap_mids[i] = b->modules.entries[i]->mid;
            snap_ready[i] = b->modules.entries[i]->ready;
            snap_mod_verbs[i] = b->modules.entries[i]->verbs;
        }
    }
    /* subscribe 的快照回复必须在 b->lock 内入队: 否则 watching 已开放后, 并发注册事件
     * 会先于快照到达, 被 channel_call 当成非本次回复丢弃。 */
    if (mode != QUERY_SUBSCRIBE) pthread_mutex_unlock(&b->lock);

    xbus_message_init(&rep);
    rep.kind = XBUS_REPLY;
    rep.req_id = msg->req_id; /* 同步回, 不用 gid */
    if (mode == QUERY_MODULE && found && snap_contract[0] != '\0') {
        xjson_writer *w = xjson_writer_create(XBUS_MAX_MESSAGE - 1024u + 1u);
        if (w == NULL) {
            code = XBUS_ERR_INTERNAL;
        } else {
            xjson_code xc = xjson_object_begin(w);
            if (xc == XJSON_OK)
                xc = xjson_key_int64(w, "mid", (int64_t)snap_mid);
            if (xc == XJSON_OK)
                xc = xjson_key_int64(w, "verbs", (int64_t)snap_verbs);
            if (xc == XJSON_OK) {
                xc = xjson_key_array_begin(w, "ops");
                for (i = 0; xc == XJSON_OK && i < snap_n; ++i)
                    xc = xjson_string(w, snap_ops[i]);
                if (xc == XJSON_OK) xc = xjson_array_end(w);
            }
            if (xc == XJSON_OK && snap_contract[0] != '\0')
                xc = xjson_key_raw_trusted(w, "contract", snap_contract);
            if (xc == XJSON_OK)
                xc = xjson_key_bool(w, "proxy", snap_proxy[0]);
            if (xc == XJSON_OK && snap_identities[0][0] != '\0')
                xc = xjson_key_string(w, "auth_identity", snap_identities[0]);
            if (xc == XJSON_OK) xc = xjson_object_end(w);
            if (xc == XJSON_OK) xc = xjson_writer_finish(w, &rep.body);
            else xjson_writer_destroy(w);

            if (xc != XJSON_OK) {
                rep.body = NULL;
                code = xc == XJSON_ERR_LIMIT ? XBUS_ERR_TOO_LARGE : XBUS_ERR_INTERNAL;
            }
        }
    } else if (rep.body == NULL) {
        data = cJSON_CreateObject();
        if (data == NULL) {
            code = XBUS_ERR_INTERNAL;
        } else if (mode == QUERY_INVALID) {
            code = XBUS_ERR_INVALID_ARG;
        } else if (mode == QUERY_STATS) {
            xbus_broker_stats st;
            kernel_snapshot kernel = {0};
            if (snapshot_stats(b, &st, &kernel) != XBUS_OK) {
                code = XBUS_ERR_INTERNAL;
            } else {
                cJSON_AddNumberToObject(data, "conns", (double)st.conns);
                cJSON_AddNumberToObject(data, "modules", (double)st.modules);
                cJSON_AddNumberToObject(data, "pending", (double)st.pending);
                add_route_stats(b, data);
                add_kernel_stats(&kernel, data);
                cJSON_AddNumberToObject(data, "requests", (double)st.requests);
                cJSON_AddNumberToObject(data, "replies", (double)st.replies);
                cJSON_AddNumberToObject(data, "notifies", (double)st.notifies);
                cJSON_AddNumberToObject(data, "errors", (double)st.errors);
                /* drops = 无目标或 REQUEST/REPLY/流帧/控制错误帧投递失败; notify_drops 单列
                 * NOTIFY 投递失败。out_backlog_bytes 只观察全局数据预算占用 (含在途发送)。 */
                cJSON_AddNumberToObject(data, "drops", (double)st.drops);
                cJSON_AddNumberToObject(data, "notify_drops", (double)st.notify_drops);
                cJSON_AddNumberToObject(data, "out_backlog_bytes",
                                        (double)xb_out_backlog_bytes(b));
            }
        } else if (mode == QUERY_HEALTH) {
            /* F-06 健康视图: 复用 stats 计数, 叠加接入层状态, 给出 live/ready/degraded。
             * 复用已有的 bus.read 接口, 不另开匿名端口, 不输出任何凭据。 */
            xbus_broker_stats st;
            kernel_snapshot kernel = {0};
            if (snapshot_stats(b, &st, &kernel) != XBUS_OK) {
                code = XBUS_ERR_INTERNAL;
            } else {
                const int mqtt_enabled = atomic_load(&b->health_mqtt_enabled);
                const int mqtt_connected = atomic_load(&b->health_mqtt_connected);
                const char* state = "ready";
                if (mqtt_enabled && !mqtt_connected) state = "degraded";
                cJSON_AddStringToObject(data, "state", state);
                cJSON_AddBoolToObject(data, "live", 1);
                cJSON_AddNumberToObject(data, "conns", (double)st.conns);
                cJSON_AddNumberToObject(data, "modules", (double)st.modules);
                cJSON_AddNumberToObject(data, "pending", (double)st.pending);
                add_route_stats(b, data);
                add_kernel_stats(&kernel, data);
                cJSON_AddNumberToObject(data, "requests", (double)st.requests);
                cJSON_AddNumberToObject(data, "replies", (double)st.replies);
                cJSON_AddNumberToObject(data, "notifies", (double)st.notifies);
                cJSON_AddNumberToObject(data, "errors", (double)st.errors);
                cJSON_AddNumberToObject(data, "drops", (double)st.drops);
                cJSON_AddNumberToObject(data, "notify_drops", (double)st.notify_drops);
                cJSON_AddNumberToObject(data, "out_backlog_bytes",
                                        (double)xb_out_backlog_bytes(b));
                const xb_operation_stats ops = xb_operation_stats_get();
                cJSON_AddNumberToObject(data, "dedup_lookups", (double)ops.lookups);
                cJSON_AddNumberToObject(data, "dedup_hits", (double)ops.hits);
                cJSON_AddNumberToObject(data, "dedup_hit_rate", ops.lookups ? (double)ops.hits / ops.lookups : 0);
                cJSON_AddNumberToObject(data, "dedup_evictions", (double)ops.evictions);
                cJSON_AddNumberToObject(data, "dedup_rejected", (double)ops.rejected);
                cJSON_AddNumberToObject(data, "dedup_bytes", (double)ops.bytes);
                cJSON_AddNumberToObject(data, "local_reconnects", (double)xb_reconnect_count());
                add_http_health(b, data);
                add_access_health(b, data);
                cJSON_AddNumberToObject(data, "mqtt_enabled", mqtt_enabled);
                cJSON_AddNumberToObject(data, "mqtt_connected", mqtt_connected);
                cJSON_AddNumberToObject(data, "proxy_count",
                                        atomic_load(&b->health_proxy_count));
                cJSON_AddNumberToObject(data, "watch_gaps",
                                        (double)atomic_load(&b->health_watch_gaps));
                cJSON_AddNumberToObject(data, "reconciles",
                                        (double)atomic_load(&b->health_reconciles));
                cJSON_AddNumberToObject(data, "last_reconcile_ok_ms",
                                        (double)atomic_load(&b->health_last_reconcile_ok_ms));
            }
        } else if (mode == QUERY_MODULE) {
            if (!found) {
                code = XBUS_ERR_NO_TARGET;
            } else {
                cJSON_AddNumberToObject(data, "mid", (double)snap_mid);
                cJSON_AddBoolToObject(data, "proxy", snap_proxy[0]);
                cJSON_AddNumberToObject(data, "verbs", (double)snap_verbs);
                arr = cJSON_AddArrayToObject(data, "ops");
                if (arr != NULL) {
                    for (i = 0; i < snap_n; ++i) {
                        cJSON_AddItemToArray(arr, cJSON_CreateString(snap_ops[i]));
                    }
                }
                if (snap_identities[0][0] != '\0')
                    cJSON_AddStringToObject(data, "auth_identity", snap_identities[0]);
            }
        } else if (mode == QUERY_LIST) {
            arr = cJSON_AddArrayToObject(data, "modules");
            if (arr != NULL) {
                for (i = 0; i < snap_mod_n; ++i) {
                    cJSON *one = cJSON_CreateObject();
                    if (one == NULL) continue;
                    cJSON_AddStringToObject(one, "name", snap_mods[i]);
                    cJSON_AddNumberToObject(one, "mid", (double)snap_mids[i]);
                    cJSON_AddNumberToObject(one, "verbs", (double)snap_mod_verbs[i]);
                    cJSON_AddBoolToObject(one, "proxy", snap_proxy[i]);
                    if (snap_contract_present[i]) cJSON_AddTrueToObject(one, "has_contract");
                    if (snap_identities[i][0] != '\0')
                        cJSON_AddStringToObject(one, "auth_identity", snap_identities[i]);
                    cJSON_AddItemToArray(arr, one);
                }
            }
        } else if (mode == QUERY_UNSUBSCRIBE) {
            /* unwatch: OK, no data */
        } else if (mode == QUERY_SUBSCRIBE) {
            cJSON_AddNumberToObject(data, "gen", (double)snap_gen);
            arr = cJSON_AddArrayToObject(data, "modules");
            if (arr != NULL) {
                for (i = 0; i < snap_mod_n; ++i) {
                    cJSON *one = cJSON_CreateObject();
                    if (one == NULL) continue;
                    cJSON_AddStringToObject(one, "name", snap_mods[i]);
                    cJSON_AddNumberToObject(one, "mid", (double)snap_mids[i]);
                    cJSON_AddNumberToObject(one, "ready", snap_ready[i]);
                    cJSON_AddNumberToObject(one, "verbs", (double)snap_mod_verbs[i]);
                    cJSON_AddItemToArray(arr, one);
                }
            }
        } else {
            code = XBUS_ERR_NOT_SUPPORTED;
        }
    }
    if (code == 0 && rep.body == NULL) {
        if (data != NULL) {
            text = cJSON_PrintUnformatted(data);
            if (text == NULL) code = XBUS_ERR_INTERNAL;
            else rep.body = text;
        } else {
            code = XBUS_ERR_INTERNAL;
        }
    }
    if (code != 0) rep.error_code = code;
    if (xb_conn_send_message(c, &rep) != XBUS_OK) {
        atomic_fetch_add_explicit(&xb_local_stats(b)->drops, 1, memory_order_relaxed);
        xb_conn_abort(c);
    }
    if (mode == QUERY_SUBSCRIBE) pthread_mutex_unlock(&b->lock);
    if (data != NULL) cJSON_Delete(data);
    xbus_message_free(&rep);
}

/* 在分片内同步编码，和普通回复一样借用目标身份。无需 pending 或模块 worker。 */
xbus_code xb_observe_state(xb_reactor *r, xb_conn *caller, xb_conn *target, uint64_t id) {
    xjson_writer *w = xjson_writer_create(XBUS_MAX_MESSAGE - 1024u);
    if (!w) return XBUS_ERR_INTERNAL;
    xjson_code xc = xjson_object_begin(w);
    if (xc == XJSON_OK) xc = xjson_key_string(w, "name", target->name);
    if (xc == XJSON_OK) xc = xjson_key_int64(w, "verbs", target->verbs);
    if (xc == XJSON_OK) xc = xjson_key_array_begin(w, "ops");
    for (int i = 0; xc == XJSON_OK && i < target->op_count; ++i)
        xc = xjson_string(w, target->ops[i]);
    if (xc == XJSON_OK) xc = xjson_array_end(w);
    if (xc == XJSON_OK)
        xc = target->module_version[0] ? xjson_key_string(w, "version", target->module_version)
                                      : xjson_key_null(w, "version");
    if (xc == XJSON_OK) xc = xjson_object_end(w);
    xbus_message reply = {.kind = XBUS_REPLY, .req_id = id};
    if (xc == XJSON_OK) xc = xjson_writer_finish(w, &reply.body);
    else xjson_writer_destroy(w);
    if (xc != XJSON_OK) return xc == XJSON_ERR_LIMIT ? XBUS_ERR_TOO_LARGE : XBUS_ERR_INTERNAL;
    xbus_code rc = xb_forward_to(target, caller, &reply, 0, NULL);
    XB_TRACE_STATE_REPLY(r, caller, target, &reply, rc);
    free(reply.body);
    return rc;
}

int xbus_broker_stats_get(const xbus_broker *b, xbus_broker_stats *out) {
    return snapshot_stats(b, out, NULL);
}

static int snapshot_stats(const xbus_broker *b, xbus_broker_stats *out, kernel_snapshot *s) {
    if (b == NULL || out == NULL) return XBUS_ERR_INVALID_ARG;
    memset(out, 0, sizeof(*out));
    registry_lock((xbus_broker *)b);
    out->conns = (uint64_t)b->connections.count;
    out->modules = (uint64_t)b->modules.count;
    out->pending = xb_hot_pending(b);
    if (s) {
        s->count = b->reactor_count;
        s->scheduler = b->scheduler;
        s->pressure_on = atomic_load(&b->pressure_on);
        s->pressure_off = atomic_load(&b->pressure_off);
        s->pressure_rejected = atomic_load(&b->pressure_rejected);
        for (int i = 0; i < b->connections.count; ++i) {
            xb_reactor *owner = b->connections.entries[i]->owner;
            if (owner) ++s->rows[owner->index].conns;
        }
    }
    for (unsigned i = 0; i < b->reactor_count; ++i) {
        const xb_reactor *r = &b->reactors[i];
        out->pending += r->slots.live;
        if (s) {
            s->rows[i].pending = r->slots.live;
            s->rows[i].capacity = r->slots.capacity;
            s->rows[i].stats = r->stats;
        }
    }
    registry_unlock((xbus_broker *)b);
    for (unsigned i = 0; i < XBUS_BROKER_MAX_REACTORS; ++i) {
        out->requests += atomic_load_explicit(&b->counters[i].requests, memory_order_relaxed);
        out->replies += atomic_load_explicit(&b->counters[i].replies, memory_order_relaxed);
        out->notifies += atomic_load_explicit(&b->counters[i].notifies, memory_order_relaxed);
        out->errors += atomic_load_explicit(&b->counters[i].errors, memory_order_relaxed);
        out->drops += atomic_load_explicit(&b->counters[i].drops, memory_order_relaxed);
        out->notify_drops += atomic_load_explicit(&b->counters[i].notify_drops, memory_order_relaxed);
    }
    out->refills = atomic_load_explicit(&b->out_budget.refills, memory_order_relaxed);
    out->collects = atomic_load_explicit(&b->out_budget.collects, memory_order_relaxed);
    out->release_slows = atomic_load_explicit(&b->out_budget.release_slows, memory_order_relaxed);
    return XBUS_OK;
}

void xbus_broker_set_access_health(xbus_broker *b, int mqtt_enabled,
                                   int mqtt_connected, int proxy_count) {
    if (b == NULL) return;
    atomic_store(&b->health_mqtt_enabled, mqtt_enabled ? 1 : 0);
    atomic_store(&b->health_mqtt_connected, mqtt_connected ? 1 : 0);
    atomic_store(&b->health_proxy_count, proxy_count < 0 ? 0 : proxy_count);
}

void xbus_broker_set_watch_health(xbus_broker *b, uint64_t watch_gaps,
                                  uint64_t reconciles, int64_t last_reconcile_ok_ms) {
    if (b == NULL) return;
    atomic_store(&b->health_watch_gaps, watch_gaps);
    atomic_store(&b->health_reconciles, reconciles);
    atomic_store(&b->health_last_reconcile_ok_ms, last_reconcile_ok_ms);
}

int xbus_broker_modules(const xbus_broker *b, char *names, size_t cap_per_name, int max_names) {
    xbus_broker *mb = (xbus_broker *)b;
    int i;
    int n = 0;
    if (mb == NULL || names == NULL || cap_per_name == 0 || max_names <= 0) return 0;
    pthread_mutex_lock(&mb->lock);
    for (i = 0; i < mb->modules.count && n < max_names; ++i) {
        snprintf(names + (size_t)n * cap_per_name, cap_per_name, "%s", mb->modules.entries[i]->name);
        ++n;
    }
    pthread_mutex_unlock(&mb->lock);
    return n;
}
