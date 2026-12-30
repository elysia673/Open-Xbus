/* core/bus/src/bus_channel.c — 模块/客户端句柄 + xbus_request 大结构体 (纯 C) */
#include "channel_internal.h"
#include "bus_local.h"

#include <xiya/json/writer.h>
#ifdef XB_STREAM_BENCH
#include "stream_probe.h"
#endif

#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <time.h>
#include <errno.h>
#include <poll.h>
#include <unistd.h>

static long long now_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (long long)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

/* DATA 和反向 WINDOW 可能同时写同一连接。竞争时等前一帧完成，
 * 不按毫秒轮询，否则每个 256 KiB 窗口都可能多等一个调度周期。 */
static int writer_cond_init(pthread_cond_t *cond) {
#ifdef __APPLE__
    return pthread_cond_init(cond, NULL);
#else
    pthread_condattr_t attr;
    int err = pthread_condattr_init(&attr);
    if (err) return err;
    err = pthread_condattr_setclock(&attr, CLOCK_MONOTONIC);
    if (!err) err = pthread_cond_init(cond, &attr);
    pthread_condattr_destroy(&attr);
    return err;
#endif
}

static int writer_wait(xbus_channel *ch, long long deadline) {
    if (!deadline) return pthread_cond_wait(&ch->writable, &ch->wlock);
#ifdef __APPLE__
    long long left = deadline - now_ms();
    if (left <= 0) return ETIMEDOUT;
    struct timespec ts = {left / 1000, (long)(left % 1000) * 1000000L};
    return pthread_cond_timedwait_relative_np(&ch->writable, &ch->wlock, &ts);
#else
    struct timespec ts = {deadline / 1000, (long)(deadline % 1000) * 1000000L};
    return pthread_cond_timedwait(&ch->writable, &ch->wlock, &ts);
#endif
}

static void writer_release(xbus_channel *ch) {
    atomic_store(&ch->writing, 0);
    if (!atomic_load(&ch->write_waiters)) return;
    pthread_mutex_lock(&ch->wlock);
    pthread_cond_signal(&ch->writable);
    pthread_mutex_unlock(&ch->wlock);
}

static xbus_code writer_acquire(xbus_channel *ch, long long deadline) {
    if (atomic_load(&ch->closed)) return XBUS_ERR_CLOSED;
    if (deadline && now_ms() >= deadline) return XBUS_ERR_TIMEOUT;
    int idle = 0;
    if (!atomic_load(&ch->write_waiters) &&
        atomic_compare_exchange_strong(&ch->writing, &idle, 1)) {
        if (!atomic_load(&ch->closed)) return XBUS_OK;
        writer_release(ch);
        return XBUS_ERR_CLOSED;
    }
    /* 先登记再重试。若与归还写权并发，要么能取到写权，要么由归还方唤醒。 */
    pthread_mutex_lock(&ch->wlock);
    atomic_fetch_add(&ch->write_waiters, 1);
    xbus_code rc = XBUS_OK;
    int err = 0;
    for (;;) {
        if (atomic_load(&ch->closed)) { rc = XBUS_ERR_CLOSED; break; }
        if (err == ETIMEDOUT || (deadline && now_ms() >= deadline)) { rc = XBUS_ERR_TIMEOUT; break; }
        if (err) { rc = XBUS_ERR_INTERNAL; break; }
        idle = 0;
        if (atomic_compare_exchange_strong(&ch->writing, &idle, 1)) break;
#ifdef XB_STREAM_BENCH
        uint64_t begin = xb_probe_start();
#endif
        err = writer_wait(ch, deadline);
#ifdef XB_STREAM_BENCH
        xb_probe_elapsed(XB_WAIT_GATE, begin);
#endif
    }
    if (atomic_fetch_sub(&ch->write_waiters, 1) > 1 && rc != XBUS_OK && !atomic_load(&ch->writing))
        pthread_cond_signal(&ch->writable);
    pthread_mutex_unlock(&ch->wlock);
    return rc;
}

/* 名字/op 本地校验: 失败在发网络之前就报, 不浪费一次往返 */
static xbus_code validate_name(const char *name) {
    return xb_module_name_ok(name) ? XBUS_OK : XBUS_ERR_INVALID_ARG;
}

static xbus_code validate_op(const char *op) {
    return xb_op_name_ok(op) ? XBUS_OK : XBUS_ERR_INVALID_ARG;
}

static xbus_code validate_mqtt_identity(const char *name, const char *identity) {
    const unsigned char *p;
    size_t identity_len;
    if (identity == NULL || identity[0] == '\0') return XBUS_OK;
    identity_len = strlen(identity);
    if (identity_len > XBUS_MQTT_IDENTITY_MAX) return XBUS_ERR_INVALID_ARG;
    for (p = (const unsigned char *)identity; *p; ++p) {
        if (*p <= 0x20 || *p == 0x7f || *p == '.' || *p == '/' ||
            *p == '+' || *p == '#') return XBUS_ERR_INVALID_ARG;
    }
    if (name == NULL || strlen(name) <= identity_len + 1u ||
        strncmp(name, identity, identity_len) != 0 || name[identity_len] != '/' ||
        name[identity_len + 1u] == '\0' || strchr(name + identity_len + 1u, '/') != NULL) {
        return XBUS_ERR_INVALID_ARG;
    }
    return XBUS_OK;
}

/* (teardown 已内联进 xbus_channel_close, 无独立 destroy 函数) */

/* 解析握手 ack: 返回 1 = 是 ack (*code = XBUS_OK 或拒绝码); 返回 0 = 不是 ack。
 * 按 JSON 解析, 不做 strstr 猜: 名字/错误文案里出现 "ok":true 子串会误判。 */
static int parse_handshake_ack(const char *line, xbus_code *code) {
    cJSON *ack = xb_json_parse(line != NULL ? line : "");
    const cJSON *ok_item;
    const cJSON *code_item;
    if (ack == NULL) return 0;
    ok_item = cJSON_GetObjectItemCaseSensitive(ack, "ok");
    if (cJSON_IsTrue(ok_item)) {
        cJSON_Delete(ack);
        *code = XBUS_OK;
        return 1;
    }
    code_item = cJSON_GetObjectItemCaseSensitive(ack, "code");
    *code = cJSON_IsNumber(code_item) ? (xbus_code)code_item->valueint : XBUS_ERR_PROTOCOL;
    cJSON_Delete(ack);
    return 1;
}

/* 建连接 + bus.open 握手 (模块/客户端共用; 不启动收消息线程) */
static xbus_code channel_open_raw(const char *socket_path, const char *name,
                                  const xbus_module *module, int forward_only, int async_client,
                                  long long deadline, xbus_channel **out) {
    int fd = -1;
    const int hello = module == NULL;
    const int no_watch = forward_only || (module && module->no_watch);
    const char *auth_identity = module ? module->auth_identity : NULL;
    const char *route_prefix = module ? module->route_prefix : NULL;
    xbus_channel *ch;
    xbus_code rc;
    long long left;
    char *line = NULL;

    *out = NULL;
    if (!socket_path || !socket_path[0]) return XBUS_ERR_INVALID_ARG;
    rc = xb_connect_unix_until(socket_path, &fd, deadline);
    if (rc != XBUS_OK) return rc;
    if ((rc = validate_name(name)) != XBUS_OK) {
        (void)close(fd);
        return rc;
    }
    if ((rc = validate_mqtt_identity(name, auth_identity)) != XBUS_OK ||
        (auth_identity && auth_identity[0] && !no_watch)) {
        (void)close(fd);
        return XBUS_ERR_INVALID_ARG;
    }
    if (route_prefix != NULL && route_prefix[0] != '\0' &&
        (rc = validate_name(route_prefix)) != XBUS_OK) {
        (void)close(fd);
        return rc;
    }

    ch = (xbus_channel *)calloc(1, sizeof(*ch));
    if (!ch) {
        (void)close(fd); /* OOM 也要关掉传入的已连接 fd, 否则泄漏 */
        return XBUS_ERR_INTERNAL;
    }
    /* 必须先置 -1: calloc 出来是 0, 失败路径 close(ch->fd) 会 close(0) 关掉 stdin */
    ch->fd = -1;
    atomic_init(&ch->closed, 0); /* C11: atomic 对象显式初始化 */
    atomic_init(&ch->destroyed, 0);
    atomic_init(&ch->opening, 0);
    atomic_init(&ch->close_requested, 0);
    atomic_init(&ch->disconnect_fired, 0);
    atomic_init(&ch->peer_gone, 0);
    if (writer_cond_init(&ch->writable)) {
        close(fd);
        free(ch);
        return XBUS_ERR_INTERNAL;
    }
    atomic_init(&ch->active_ops, 0);
    atomic_init(&ch->deliveries, 0);
    ch->ring_fd = -1;
    ch->hot_wake[0] = ch->hot_wake[1] = -1;
    atomic_init(&ch->route_mask, 0);
    for (unsigned i = 0; i < XB_ALL_SLOTS; ++i) atomic_init(&ch->return_ticket[i], 0);
    for (unsigned i = 0; i < XB_SHM_SLOTS; ++i) atomic_init(&ch->return_hint[i], 0);
    atomic_init(&ch->wire_barrier, 0);
    atomic_init(&ch->writing, 0);
    atomic_init(&ch->write_waiters, 0);
    pthread_mutex_init(&ch->wlock, NULL);
    atomic_init(&ch->reading, 0);
    pthread_mutex_init(&ch->life_mtx, NULL);
    pthread_mutex_init(&ch->ready_mtx, NULL);
    pthread_cond_init(&ch->ready_cond, NULL);
    pthread_mutex_init(&ch->reg_mtx, NULL);
    pthread_cond_init(&ch->reg_cond, NULL);
    pthread_mutex_init(&ch->stream_lock, NULL);
    pthread_cond_init(&ch->stream_done, NULL);
    pthread_mutex_init(&ch->operations.mu, NULL);
    ch->next_req = 1;
    ch->proto_ver = (int)XBUS_PROTOCOL_VERSION;

    ch->fd = fd;
    snprintf(ch->name, sizeof(ch->name), "%s", name);
    ch->reader.fd = fd;

    {
        static const char *verb_names[] = {"open",  "close",  "read", "write",
                                           "delete", "search", "start", "stop",
                                           "update", "list", "execute",
                                           "subscribe", "unsubscribe"};
        const int verb_count = (int)(sizeof(verb_names) / sizeof(verb_names[0]));
        xjson_writer *w = xjson_writer_create(32768);
        if (w == NULL) {
            xbus_channel_close(ch);
            return XBUS_ERR_INTERNAL;
        }

#define HS_WRITE(call)                                                        \
    do {                                                                      \
        xjson_code xc_ = (call);                                              \
        if (xc_ != XJSON_OK) {                                                \
            xjson_writer_destroy(w);                                          \
            xbus_channel_close(ch);                                           \
            return xc_ == XJSON_ERR_LIMIT ? XBUS_ERR_TOO_LARGE               \
                                          : XBUS_ERR_INTERNAL;                \
        }                                                                     \
    } while (0)

        HS_WRITE(xjson_object_begin(w));
        HS_WRITE(xjson_key_int64(w, "xbus", XBUS_PROTOCOL_VERSION));

        HS_WRITE(xjson_key_array_begin(w, "ver"));
        HS_WRITE(xjson_int64(w, 1));
        HS_WRITE(xjson_int64(w, XBUS_PROTOCOL_VERSION));
        HS_WRITE(xjson_array_end(w));

        HS_WRITE(xjson_key_int64(w, "feat",
                                 XBUS_FEAT_CLOSED_VERBS | XBUS_FEAT_MQTT_IDENTITY | XBUS_FEAT_STREAM |
                                     (hello ? 0u : (uint32_t)XBUS_FEAT_HEARTBEAT)));
        HS_WRITE(xjson_key_string(w, "role", hello ? "client" : "module"));
        HS_WRITE(xjson_key_string(w, "name", name));
        if (async_client) HS_WRITE(xjson_key_bool(w, "rpc_cancel", 1));
        if (!forward_only && !auth_identity && !route_prefix) {
            const char *group = xb_shm_group();
            if (*group) {
                HS_WRITE(xjson_key_string(w, "shm_v5", group));
                if (!hello) HS_WRITE(xjson_key_bool(w, "shm_return", 1));
                ch->reader.accept_fd = hello ? 0 : 2;
            }
            xb_hot_offer(ch, !hello);
            if (ch->rendezvous[0]) HS_WRITE(xjson_key_string(w, "local_offer", ch->rendezvous));
        }

        if (module && module->verbs != 0) {
            HS_WRITE(xjson_key_array_begin(w, "verbs"));
            for (int i = 0; i < verb_count; ++i) {
                if ((module->verbs & (1u << i)) != 0)
                    HS_WRITE(xjson_string(w, verb_names[i]));
            }
            HS_WRITE(xjson_array_end(w));
        }

        if (module && module->op_count > 0) {
            HS_WRITE(xjson_key_array_begin(w, "ops"));
            for (int i = 0; i < module->op_count; ++i)
                HS_WRITE(xjson_string(w, module->ops[i]));
            HS_WRITE(xjson_array_end(w));
        }
        if (route_prefix && route_prefix[0])
            HS_WRITE(xjson_key_string(w, "route", route_prefix));
        if (module && module->ready_gate)
            HS_WRITE(xjson_key_bool(w, "ready", 0));
        if (no_watch)
            HS_WRITE(xjson_key_bool(w, "no_watch", 1));
        if (module && module->contract_json)
            HS_WRITE(xjson_key_string(w, "contract", module->contract_json));
        if (auth_identity && auth_identity[0])
            HS_WRITE(xjson_key_string(w, "auth_identity", auth_identity));
        if (module && module->version && module->version[0])
            HS_WRITE(xjson_key_string(w, "module_version", module->version));
        if (forward_only)
            HS_WRITE(xjson_key_bool(w, "forward_only", 1));

        HS_WRITE(xjson_object_end(w));
#undef HS_WRITE

        char *hs = NULL;
        const xjson_code xc = xjson_writer_finish(w, &hs);
        if (xc != XJSON_OK) {
            xbus_channel_close(ch);
            return xc == XJSON_ERR_LIMIT ? XBUS_ERR_TOO_LARGE : XBUS_ERR_INTERNAL;
        }

        left = deadline - now_ms();
        rc = left <= 0 ? XBUS_ERR_TIMEOUT : xb_send_line_dl(ch->fd, hs, strlen(hs), (int)left);
        free(hs);
        if (rc != XBUS_OK) {
            /* 对端可能在读我们握手之前就回了拒绝并关连接 (例如连接槽满):
             * 拒绝行已在接收队列里。先读一次再定错误码, 别把"满了"报成"断了"。 */
            char *early = NULL;
            xbus_code ack_code = rc;
            left = deadline - now_ms();
            if (left <= 0 || rc == XBUS_ERR_PROTOCOL) rc = XBUS_ERR_TIMEOUT;
            else if (xb_reader_read(&ch->reader, &early, left < 300 ? (int)left : 300) == XBUS_OK &&
                parse_handshake_ack(early, &ack_code)) {
                rc = ack_code;
            }
            xbus_channel_close(ch);
            return rc;
        }
    }
    left = deadline - now_ms();
    rc = left <= 0 ? XBUS_ERR_TIMEOUT : xb_reader_read(&ch->reader, &line, left < 3000 ? (int)left : 3000);
    if (now_ms() >= deadline) rc = XBUS_ERR_TIMEOUT;
    if (rc != XBUS_OK) {
        xbus_channel_close(ch);
        return rc;
    }
    {
        xbus_code ack_code = XBUS_ERR_PROTOCOL;
        if (!parse_handshake_ack(line, &ack_code)) ack_code = XBUS_ERR_PROTOCOL;
        if (ack_code == XBUS_OK) {
            cJSON *ack2 = xb_json_parse(line != NULL ? line : "");
            const cJSON *mid_item =
                ack2 != NULL ? cJSON_GetObjectItemCaseSensitive(ack2, "mid") : NULL;
            if (ack2 != NULL && cJSON_IsNumber(mid_item) && mid_item->valuedouble >= 0 &&
                mid_item->valuedouble <= 4294967295.0) {
                ch->self_mid = (uint32_t)mid_item->valuedouble;
            }
            if (ack2 != NULL) {
                ch->cancel_peer = async_client && cJSON_IsTrue(cJSON_GetObjectItemCaseSensitive(ack2, "rpc_cancel"));
                ch->return_peer = cJSON_IsTrue(cJSON_GetObjectItemCaseSensitive(ack2, "shm_return"));
                ch->shared_peer = cJSON_IsTrue(cJSON_GetObjectItemCaseSensitive(ack2, "shm_v5"));
                const cJSON *domain = cJSON_GetObjectItemCaseSensitive(ack2, "route_domain");
                if (ch->shared_peer && cJSON_IsString(domain) && strlen(domain->valuestring) == 32)
                    memcpy(ch->route_domain, domain->valuestring, sizeof ch->route_domain);
                const cJSON *feat_item = cJSON_GetObjectItemCaseSensitive(ack2, "feat");
                double feat_d = cJSON_IsNumber(feat_item) ? feat_item->valuedouble : -1.0;
                if (feat_d >= 0.0 && feat_d <= 4294967295.0 &&
                    feat_d == (double)(uint32_t)feat_d) {
                    ch->peer_feat = (uint32_t)feat_d;
                }
                const cJSON *ver_item = cJSON_GetObjectItemCaseSensitive(ack2, "xbus");
                if (cJSON_IsNumber(ver_item) && ver_item->valuedouble >= 1 &&
                    ver_item->valuedouble <= 255) {
                    ch->proto_ver = (int)ver_item->valuedouble;
                }
            }
            if (ack2 != NULL) cJSON_Delete(ack2);
            if ((ch->peer_feat & XBUS_FEAT_CLOSED_VERBS) == 0) {
                xbus_channel_close(ch);
                return XBUS_ERR_VERSION;
            }
            if (route_prefix != NULL && route_prefix[0] != '\0' &&
                (ch->peer_feat & XBUS_FEAT_ROUTE_PREFIX) == 0) {
                xbus_channel_close(ch);
                return XBUS_ERR_NOT_SUPPORTED;
            }
            /* ack 版本必须是本库支持的范围; 否则后续帧都编码/解码不了 */
            if (ch->proto_ver < 1 || ch->proto_ver > (int)XBUS_PROTOCOL_VERSION) {
                line = NULL;
                xbus_channel_close(ch);
                return XBUS_ERR_VERSION;
            }
        }
        line = NULL; /* 读取器内部缓冲, 不 free */
        if (ack_code != XBUS_OK) {
            xbus_channel_close(ch);
            return ack_code;
        }
    }
    xb_hot_finish(ch);
    ch->reader.accept_fd = 0;
    if (ch->reader.received_plus_one) {
        int received = ch->reader.received_plus_one - 1;
        ch->reader.received_plus_one = 0;
        if (ch->shared_peer && !hello && !ch->hot) ch->shared = xb_shm_receive(received);
        close(received);
        if (ch->shared && ch->reader.event_plus_one) {
            int fd = ch->reader.event_plus_one - 1, type = 0;
            socklen_t size = sizeof type;
            ch->reader.event_plus_one = 0;
            if (!getsockopt(fd, SOL_SOCKET, SO_TYPE, &type, &size) && type == SOCK_DGRAM)
                ch->ring_fd = fd;
            else close(fd);
        }
        if (ch->shared) {
            /* 只在校验并持有请求区描述符后才放行共享请求。 */
            xbus_frame_header h = {.message_type = XBUS_FRAME_PING, .interface_id = XB_SHM_CONFIRM,
                                   .sequence = ++ch->seq_out};
            uint8_t frame[XBUS_FRAME_HEADER_SIZE];
            size_t size = 0;
            left = deadline - now_ms();
            if (xbus_frame_encode_version(&h, (uint16_t)ch->proto_ver, NULL, 0, NULL, 0,
                                          frame, sizeof frame, &size) != XBUS_FRAME_OK)
                rc = XBUS_ERR_INTERNAL;
            else {
                int ro = -1;
                if (ch->return_peer && ch->ring_fd >= 0) ch->returns = xb_shm_create(&ro);
                size_t sent = 0;
                if (ro >= 0) {
                    struct iovec vec = {frame, size};
                    struct msghdr hdr = {.msg_iov = &vec, .msg_iovlen = 1};
                    long n = xb_shm_send_fd(ch->fd, &hdr, MSG_DONTWAIT, ro, -1);
                    close(ro);
                    if (n > 0) sent = (size_t)n;
                    else { xb_shm_free(ch->returns); ch->returns = NULL; }
                }
                left = deadline - now_ms();
                rc = sent == size ? XBUS_OK : left <= 0 ? XBUS_ERR_TIMEOUT :
                    xb_send_frame_dl(ch->fd, frame + sent, size - sent, (int)left);
            }
            if (rc != XBUS_OK) { xbus_channel_close(ch); return rc; }
        }
    }
    ch->framed = 1; /* 握手之后全部走二进制帧 */
    /* 心跳只在模块侧启用: 客户端不进路由表, 空闲是常态, 不该被租约回收。
     * 双方都宣告才生效 —— 老 broker 不认 PING, 发了会被当协议错。 */
    if (!hello && (ch->peer_feat & XBUS_FEAT_HEARTBEAT) != 0) {
        ch->hb_interval_ms = XB_HEARTBEAT_INTERVAL_MS;
        ch->hb_lease_ms = XB_LEASE_TIMEOUT_MS;
        ch->last_ping_ms = now_ms();
        ch->hb_last_alive_ms = ch->last_ping_ms;
    }
    *out = ch;
    return XBUS_OK;
}

/* ---------------- xbus_request 大结构体 ---------------- */

xbus_code xbus_request_set_body(xbus_request *r, const char *body_json) {
    char *copy;
    if (!r) return XBUS_ERR_INVALID_ARG;
    if (!xb_body_is_json(body_json)) return XBUS_ERR_INVALID_ARG;
    free(r->reply_body);
    r->reply_body = NULL;
    if (!body_json || body_json[0] == '\0') return XBUS_OK;
    copy = strdup(body_json);
    if (!copy) return XBUS_ERR_INTERNAL;
    r->reply_body = copy;
    return XBUS_OK;
}

void xbus_request_fail(xbus_request *r, int code) {
    if (r) r->error_code = code;
}

void xbus_request_defer(xbus_request *r) {
    if (r) r->deferred = 1;
}

xbus_channel *xbus_request_channel(xbus_request *r) { return r ? r->channel : NULL; }

/* ---------------- 模块注册 / 客户端 ---------------- */

static void channel_fire_disconnect(xbus_channel *ch) {
    if (!ch->on_disconnect) return;
    if (atomic_exchange(&ch->disconnect_fired, 1)) return;
    ch->on_disconnect(ch->user);
}

static xbus_code channel_read(xbus_channel *ch, xbus_message *out, int timeout_ms,
                              long long *deadline, int *handled_stream, int *more);

/* 只有 worker 的普通自动回复可以合并。缓冲非空期间持有帧写权，避免
 * REGISTER、延迟回复和流插入。辅助线程仅在 worker 被后续回调拖住时发送。 */
enum { XB_REPLY_MAX_WAIT_US = 200 };
typedef struct {
    xbus_channel *ch;
    pthread_mutex_t lock;
    pthread_cond_t ready;
    pthread_t thread;
    int stop, sleeping;
    unsigned count;
    size_t len;
    uint64_t due;
    uint8_t buf[16384];
} reply_batch;

static void flush_replies(reply_batch *q) {
    xbus_channel *ch = q->ch;
    if (xb_send_frame(ch->fd, q->buf, q->len) != XBUS_OK) {
        shutdown(ch->fd, SHUT_RDWR);
        q->stop = 1;
    }
    q->len = q->count = 0;
    writer_release(ch);
}

static void *reply_sender(void *arg) {
    reply_batch *q = arg;
    pthread_mutex_lock(&q->lock);
    while (!q->stop) {
        if (!q->count) {
            q->sleeping = 1;
            pthread_cond_wait(&q->ready, &q->lock);
            q->sleeping = 0;
            continue;
        }
        uint64_t now = xb_sample_us();
        if (now >= q->due) {
            flush_replies(q);
            continue;
        }
#ifdef __APPLE__
        uint64_t wait = q->due - now;
        struct timespec ts = {0, (long)wait * 1000};
        int rc = pthread_cond_timedwait_relative_np(&q->ready, &q->lock, &ts);
#else
        struct timespec ts = {q->due / 1000000, (long)(q->due % 1000000) * 1000};
        int rc = pthread_cond_timedwait(&q->ready, &q->lock, &ts);
#endif
        if (rc && rc != ETIMEDOUT && q->count) flush_replies(q);
    }
    if (q->count) flush_replies(q);
    pthread_mutex_unlock(&q->lock);
    return NULL;
}

static reply_batch *start_sender(xbus_channel *ch) {
    reply_batch *q = calloc(1, sizeof *q);
    if (!q) return NULL;
    q->ch = ch;
    if (!pthread_mutex_init(&q->lock, NULL)) {
        if (!writer_cond_init(&q->ready)) {
            if (!pthread_create(&q->thread, NULL, reply_sender, q)) return q;
            pthread_cond_destroy(&q->ready);
        }
        pthread_mutex_destroy(&q->lock);
    }
    free(q);
    return NULL;
}

static void stop_sender(reply_batch *q) {
    if (!q) return;
    pthread_mutex_lock(&q->lock);
    q->stop = 1;
    pthread_cond_signal(&q->ready);
    pthread_mutex_unlock(&q->lock);
    pthread_join(q->thread, NULL);
    pthread_cond_destroy(&q->ready);
    pthread_mutex_destroy(&q->lock);
    free(q);
}

static unsigned paired_return(xbus_channel *ch, uint64_t ticket, int take);

static int batch_reply(xbus_channel *ch, reply_batch **sender, xbus_message *m, int more) {
    if ((!more && !*sender) || !m->req_id || (m->req_id & XB_HOT_TICKET) ||
        (ch->returns && paired_return(ch, m->req_id, 0)) ||
        atomic_load(&ch->closed) || atomic_load(&ch->write_waiters)) return 0;
    if (!*sender) *sender = start_sender(ch);
    reply_batch *q = *sender;
    if (!q) return 0;
    pthread_mutex_lock(&q->lock);
    int queued = 0, idle = 0;
    if (!q->stop && (q->count || (more && atomic_compare_exchange_strong(&ch->writing, &idle, 1)))) {
        xbus_message msg = *m;
        msg.sequence = ch->seq_out + 1;
        msg.src_id = ch->self_mid;
        size_t len;
        if (xb_frame_encode_until(&msg, (uint16_t)ch->proto_ver, 0, q->buf + q->len,
                                  sizeof q->buf - q->len, &len) == XBUS_OK) {
            ch->seq_out = msg.sequence;
            q->len += len;
            uint64_t now = xb_sample_us();
            if (!q->count++) {
                q->due = now + XB_REPLY_MAX_WAIT_US;
                if (q->sleeping) pthread_cond_signal(&q->ready);
            }
            queued = 1;
            if (!more || q->count == 16 || now >= q->due) flush_replies(q);
        } else if (q->count) flush_replies(q);
        else writer_release(ch);
    }
    pthread_mutex_unlock(&q->lock);
    return queued;
}

static void *worker_main(void *arg) {
    reply_batch *sender = NULL;
    xbus_channel *ch = (xbus_channel *)arg;
    /* 等 on_ready 完成后再开始处理消息, 避免 handler 抢跑 */
    pthread_mutex_lock(&ch->ready_mtx);
    while (!ch->ready && !atomic_load(&ch->closed)) {
        pthread_cond_wait(&ch->ready_cond, &ch->ready_mtx);
    }
    pthread_mutex_unlock(&ch->ready_mtx);
    xb_hot_worker(ch);
    long long next_expire = 0;
    while (!atomic_load(&ch->closed)) {
        xbus_message in;
        xbus_message cached;
        xbus_code rc;
        xbus_request r;
        int hrc;
        /* 即使模块不再接收请求，也要归还过期结果占用的全局预算。 */
        const long long tick = now_ms();
        if (tick >= next_expire) {
            xb_operation_expire(&ch->operations, tick);
            xb_stream_expire(ch, tick);
            next_expire = tick + 1000;
        }

        if (ch->hb_interval_ms > 0) {
            long long now = tick;
            /* 反向通路失效: 发得出去但一个帧都回不来 (broker 侧半开)。
             * 基线由任何入站帧与"刚服务完一个请求"刷新, 所以长 handler 不会自伤。 */
            if (now - ch->hb_last_alive_ms > ch->hb_lease_ms) break;
            if (now - ch->last_ping_ms >= ch->hb_interval_ms) {
                xbus_message ping;
                xbus_message_init(&ping);
                ping.kind = XBUS_PING;
                ch->last_ping_ms = now;
                rc = xbus_channel_write(ch, &ping);
                xbus_message_free(&ping);
                if (rc != XBUS_OK) break;
            }
        }

        if (ch->hot && xb_hot_dispatch(ch)) continue;
        xbus_message_init(&in);
        long long deadline = 0;
        int handled_stream = 0, more = 0;
        rc = channel_read(ch, &in, 200, &deadline, &handled_stream, &more);
        if (rc == XBUS_ERR_TIMEOUT) continue;
        if (rc != XBUS_OK) {
            xbus_message_free(&in);
            break;
        }

        if (handled_stream || in.kind == XBUS_PONG) {
            xbus_message_free(&in);
            continue;
        }
        if (in.kind == XBUS_PING) { /* 只有模块发这个类型 */
            xbus_message_free(&in);
            continue;
        }

        if (in.kind == XBUS_REGISTER_ACK) {
            pthread_mutex_lock(&ch->reg_mtx);
            if (in.req_id == ch->reg_wait_id) {
                ch->reg_err = in.error_code;
                ch->reg_done = 1;
                pthread_cond_broadcast(&ch->reg_cond);
            }
            pthread_mutex_unlock(&ch->reg_mtx);
            xbus_message_free(&in);
            continue;
        }
        if (in.kind == XBUS_REPLY) { /* 模块句柄不发 REQUEST, 不应有回复进来 */
            xbus_message_free(&in);
            continue;
        }

        xbus_message_init(&cached);
        /* 慢 handler 前面积压的请求可能早已超时。拒绝前不占用去重槽位。 */
        const int eligible = xb_refresh_budget(&in, deadline);
        const int dedup = eligible && !ch->forward_only && in.kind == XBUS_REQUEST && in.operation_id;
        int handled = dedup && xb_operation_prepare(&ch->operations, &in, &cached);
        if (!handled && (!eligible || (dedup && !xb_refresh_budget(&in, deadline)))) {
            if (dedup) xb_operation_cancel(&ch->operations, in.req_id);
            cached.kind = XBUS_REPLY;
            cached.req_id = in.req_id;
            cached.error_code = XBUS_ERR_TIMEOUT;
            handled = 1;
        }
        if (handled) {
            (void)xbus_channel_write(ch, &cached);
            xbus_message_free(&cached);
            xbus_message_free(&in);
            if (ch->hb_interval_ms > 0) ch->hb_last_alive_ms = now_ms();
            continue;
        }
        xbus_message_free(&cached);

        memset(&r, 0, sizeof(r));
        r.kind = in.kind;
        r.req_id = in.req_id;
        r.src = in.src ? in.src : "";
        r.dst = in.dst ? in.dst : "";
        r.op = in.op ? in.op : "";
        r.body = in.body;
        r.timeout_ms = in.timeout_ms;
        r.channel = ch;
        r.user = ch->user;
        r.operation_id = in.operation_id;
        r.operation_source = in.operation_source;

        hrc = ch->handler ? ch->handler(&r) : XBUS_ERR_NOT_SUPPORTED;
        if (in.kind == XBUS_REQUEST && !r.deferred) {
            xbus_message reply;
            int ec = r.error_code;
            char *body = r.reply_body;
            r.reply_body = NULL;
            if (ec == 0 && hrc != 0) ec = hrc;
            xbus_message_init(&reply);
            reply.kind = XBUS_REPLY;
            reply.req_id = in.req_id;
            reply.body = body; /* 所有权转移, 由 message_free 释放 */
            reply.error_code = ec;
            if (in.operation_id || !batch_reply(ch, &sender, &reply, more))
                (void)xbus_channel_write(ch, &reply);
            xbus_message_free(&reply);
        } else {
            /* NOTIFY, 或 handler 调了 xbus_request_defer() 声明"回复稍后自己发":
             * 两种情况这里都不发 REPLY。reply_body 兜底释放 —— defer 的语义是回复由调用方
             * 自己组 (它必须先把 req_id/body 深拷贝走, 因为 r 是本函数的栈对象)。 */
            free(r.reply_body);
            r.reply_body = NULL;
        }
        xbus_message_free(&in);
        /* handler 可能阻塞远超租约 (网关代理等 MQTT 回包最长 10 分钟)。刚服务完一个
         * 请求就是反向通路活着的证据, 必须重置基线, 否则下一轮直接判死退出 ——
         * 连接还在、注册表还在, 但再没人处理请求 (假在线)。 */
        if (ch->hb_interval_ms > 0) ch->hb_last_alive_ms = now_ms();
    }
    stop_sender(sender);
    xb_hot_worker(NULL);
    xb_hot_disconnect(ch);
    if (!atomic_load(&ch->closed)) atomic_store(&ch->peer_gone, 1);
    xb_stream_shutdown(ch);
    if (!atomic_load(&ch->closed)) {
        /* 先置 peer_gone 再回调: 回调可能被调用方的锁挡住 (甚至可能早于调用方登记句柄),
         * 而置位是无条件的, 于是"回调没赶上"的观察者仍能从状态查询里拿到事实。 */
        channel_fire_disconnect(ch); /* Broker 掉线等非 close 退出: 补 on_disconnect */
    }
    return NULL;
}

static xbus_code module_attach(xbus_channel *ch, const xbus_module *module,
                               xbus_channel **out) {
    ch->handler = module->handler;
    ch->stream_handler = module->stream_handler;
    ch->user = module->user;
    ch->is_module = 1; /* 模块句柄: 禁止主动发 REQUEST / 同步 call */
    ch->on_disconnect = module->on_disconnect;
    {
        /* handler 调用链上现在有约 128KB 帧栈缓冲 (write 与 encode 各 64K),
         * 默认 512KB 线程栈给深递归 handler 的余量偏小, 显式给 1MB。 */
        pthread_attr_t attr;
        int prc;
        pthread_attr_init(&attr);
        pthread_attr_setstacksize(&attr, 1024 * 1024);
        prc = pthread_create(&ch->worker, &attr, worker_main, ch);
        pthread_attr_destroy(&attr);
        if (prc != 0) {
            xbus_channel_close(ch); /* worker_started 仍为 0, close 不会 join */
            return XBUS_ERR_INTERNAL;
        }
    }
    ch->worker_started = 1;
    atomic_store(&ch->opening, 1); /* 到 on_ready 收尾完, 句柄归本路径所有 */
    atomic_store(&ch->in_on_ready, 1);
    /* 先跑 on_ready 再放行 worker: on_ready 内可安全用 ch 发通知, 且不会与 handler 抢跑 */
    if (module->on_ready) module->on_ready(module->user, ch); /* 初始化完成后才 ready */
    atomic_store(&ch->in_on_ready, 0);
    if (atomic_load(&ch->close_requested)) {
        /* on_ready 里 abort 式 close: 延迟的 teardown 在这里执行, 调用方拿到 CLOSED
         * 而不是一个已释放的句柄。opening 必须在 life_mtx 下清: 否则并发 close 可能
         * "见 opening=1 只登记", 登记落在本路径 teardown 之后 → 写已释放内存。 */
        pthread_mutex_lock(&ch->life_mtx);
        atomic_store(&ch->opening, 0);
        pthread_mutex_unlock(&ch->life_mtx);
        xbus_channel_close(ch);
        *out = NULL;
        return XBUS_ERR_CLOSED;
    }
    /* 收尾段整体与 close 的 opening 检查在同一 life_mtx 下串行: 清 opening、复查
     * close_requested、放行 worker、写 *out 相对并发 close 必须原子。否则有两种交错:
     *   close 见 opening=1 只登记, 但登记落在复查之后 → 无人 teardown (句柄泄漏);
     *   close 见 opening=0 直接 teardown → 本路径摸已释放的 ready_mtx/内存。
     * 锁序 life_mtx→ready_mtx 与 close 一致; 解锁后本路径不再触碰 ch。 */
    pthread_mutex_lock(&ch->life_mtx);
    atomic_store(&ch->opening, 0);
    if (atomic_load(&ch->close_requested)) {
        pthread_mutex_unlock(&ch->life_mtx);
        xbus_channel_close(ch); /* close 自己拿 life_mtx, 必须锁外调 */
        *out = NULL;
        return XBUS_ERR_CLOSED;
    }
    pthread_mutex_lock(&ch->ready_mtx);
    ch->ready = 1;
    pthread_cond_broadcast(&ch->ready_cond);
    pthread_mutex_unlock(&ch->ready_mtx);
    *out = ch;
    pthread_mutex_unlock(&ch->life_mtx);
    return XBUS_OK;
}


/* 模块注册入口: 建连 + role=module 握手 -> 绑定 handler/user -> 起收消息 worker
 * -> 回调 on_ready -> 放行 worker。
 * 重名由 Broker 在握手段拒绝 (NAME_TAKEN), 这里不预检。 */
static xbus_code module_open(const char *socket_path, const xbus_module *module,
                             int forward_only, xbus_channel **out) {
    xbus_channel *ch = NULL;
    xbus_code rc;

    if (!out) return XBUS_ERR_INVALID_ARG;
    *out = NULL;
    if (xbus_abi_version() != XBUS_ABI_VERSION) return XBUS_ERR_VERSION;
    /* 每个模块至少支持一种处理方式。 */
    if (!module || !module->name || (!module->handler && !module->stream_handler)) return XBUS_ERR_INVALID_ARG;
    /* 注册边界封闭: op 必须是 13 verb 之一, 且对应位已在 verbs 声明。 */
    if ((rc = xb_module_contract_validate(module->verbs, module->ops, module->op_count)) != XBUS_OK)
        return rc;
    if ((rc = xb_contract_validate(module->contract_json)) != XBUS_OK) return rc;
    if ((rc = xb_module_version_validate(module->version)) != XBUS_OK) return rc;
    rc = channel_open_raw(socket_path, module->name, module, forward_only, 0,
                          now_ms() + XB_OPEN_TIMEOUT_MS, &ch);
    if (rc != XBUS_OK) return rc;
    /* 老 broker 不认识握手里的 ops: 它不会有 op 表/method_id, 静默降级会让模块
     * 误以为自己声明了能力。显式拒绝, 让调用方决定是否退回字符串 op。 */
    if (module->op_count > 0 && (xbus_channel_peer_features(ch) & XBUS_FEAT_MID_REGISTER) == 0) {
        xbus_channel_close(ch);
        return XBUS_ERR_NOT_SUPPORTED;
    }
    if (module->auth_identity != NULL && module->auth_identity[0] != '\0' &&
        (xbus_channel_peer_features(ch) & XBUS_FEAT_MQTT_IDENTITY) == 0) {
        xbus_channel_close(ch);
        return XBUS_ERR_NOT_SUPPORTED;
    }
    if (module->route_prefix != NULL && module->route_prefix[0] != '\0' &&
        (xbus_channel_peer_features(ch) & XBUS_FEAT_ROUTE_PREFIX) == 0) {
        xbus_channel_close(ch);
        return XBUS_ERR_NOT_SUPPORTED;
    }
    ch->forward_only = forward_only;
    return module_attach(ch, module, out);
}

xbus_code xbus_module_open(const char *path, const xbus_module *module, xbus_channel **out) {
    return module_open(path, module, 0, out);
}

xbus_code xb_proxy_open(const char *path, const xbus_module *module, xbus_channel **out) {
    return module_open(path, module, 1, out);
}


xbus_code xbus_client_open(const char *socket_path, const char *name, xbus_channel **out) {
    if (!out) return XBUS_ERR_INVALID_ARG;
    *out = NULL;
    if (xbus_abi_version() != XBUS_ABI_VERSION) return XBUS_ERR_VERSION;
    return xb_client_open_until(socket_path, name, now_ms() + XB_OPEN_TIMEOUT_MS, out);
}

xbus_code xb_client_open_until(const char *path, const char *name, long long deadline,
                                 xbus_channel **out) {
    return channel_open_raw(path, name, NULL, 0, 0, deadline, out);
}

xbus_code xb_async_open(const char *path, const char *name, xbus_channel **out) {
    if (xbus_abi_version() != XBUS_ABI_VERSION) return XBUS_ERR_VERSION;
    return channel_open_raw(path, name, NULL, 0, 1, now_ms() + XB_OPEN_TIMEOUT_MS, out);
}

/* SDK 的 drive 是唯一队列所有者。写权一直保留到队列排空，防止裸通道写入半帧。
 * 未提交的帧可以撤销。已经短写的帧必须写完，超时只能断开这条连接。 */
typedef struct xb_tx {
    struct xb_tx *next;
    size_t len, sent;
    long long deadline;
    uint64_t ticket;
    xbus_code *receipt; /* notify 的等待命令在结算前一直存活 */
    unsigned char data[];
} xb_tx;

static int tx_acquire(xbus_channel *ch) {
    if (ch->tx_head) return 1;
    int idle = 0;
    return atomic_compare_exchange_strong(&ch->writing, &idle, 1);
}

static xbus_code tx_append(xbus_channel *ch, const void *data, size_t len, long long deadline,
                           uint64_t ticket, xbus_code *receipt) {
    /* 控制帧另留余量，单个慢连接不能无限积压编码副本。 */
    size_t limit = XB_STREAM_OUT_MAX_BYTES + (ticket || receipt ? 0 : XB_OUT_MAX_BYTES);
    if (ch->tx_bytes + sizeof(xb_tx) + len > limit) return XBUS_ERR_UNAVAILABLE;
    xb_tx *t = malloc(sizeof *t + len);
    if (!t) return XBUS_ERR_INTERNAL;
    *t = (xb_tx){.len = len, .deadline = deadline ? deadline : now_ms() + XB_WRITE_DEADLINE_MS,
                 .ticket = ticket, .receipt = receipt};
    memcpy(t->data, data, len);
    if (ch->tx_tail) ch->tx_tail->next = t;
    else ch->tx_head = t;
    ch->tx_tail = t;
    ch->tx_bytes += sizeof *t + len;
    return XBUS_OK;
}

static void tx_remove(xbus_channel *ch, xb_tx *prev, xb_tx *t, xbus_code result) {
    if (prev) prev->next = t->next;
    else ch->tx_head = t->next;
    if (ch->tx_tail == t) ch->tx_tail = prev;
    if (t->receipt) *t->receipt = result;
    ch->tx_bytes -= sizeof *t + t->len;
    free(t);
    if (!ch->tx_head) writer_release(ch);
}

void xb_tx_discard(xbus_channel *ch, uint64_t ticket) {
    xb_tx *prev = NULL;
    for (xb_tx *t = ch->tx_head, *next; t; t = next) {
        next = t->next;
        if (!ticket || (!t->sent && t->ticket == ticket)) tx_remove(ch, prev, t, XBUS_ERR_CLOSED);
        else prev = t;
    }
}

/* 返回 0 表示排空，正数是下一次写截止时间，负数表示连接不可复用。 */
long long xb_tx_pump(xbus_channel *ch) {
    for (unsigned n = 0, attempts = 0; ch->tx_head && n < 64 && attempts < 64; ++attempts) {
        xb_tx *t = ch->tx_head;
        long long now = now_ms();
        if (now >= t->deadline) {
            if (t->sent || t->ticket) return -1;
            tx_remove(ch, NULL, t, XBUS_ERR_TIMEOUT);
            ++n;
            continue;
        }
        /* 不越过过期帧。一次最多提交 16 条，整轮仍限制为 64 帧。 */
        xb_write_result result;
        if (!t->next) {
            result = xb_transport_write(ch->fd, t->data + t->sent, t->len - t->sent);
        } else {
            struct iovec vec[16];
            unsigned count = 0;
            for (xb_tx *part = t; part && count < 16 && n + count < 64 && now < part->deadline;
                 part = part->next)
                vec[count++] = (struct iovec){part->data + part->sent, part->len - part->sent};
            result = xb_transport_writev(ch->fd, vec, (int)count, NULL, NULL);
        }
        if (result.status == XB_WRITE_INTERRUPTED) continue;
        if (result.status == XB_WRITE_BLOCKED) break;
        if (result.status == XB_WRITE_ERROR) return -1;
        while (result.bytes) {
            t = ch->tx_head;
            size_t left = t->len - t->sent;
            if (result.bytes < left) {
                t->sent += result.bytes;
                break;
            }
            result.bytes -= left;
            tx_remove(ch, NULL, t, XBUS_OK);
            ++n;
        }
    }
    return ch->tx_head ? ch->tx_head->deadline : 0;
}

void xb_cancel_frame(xbus_channel *ch, uint64_t ticket) {
    if (!ch->cancel_peer || !tx_acquire(ch)) return;
    xbus_frame_header h = {.message_type = XBUS_FRAME_PING, .interface_id = XB_RPC_CANCEL,
                           .sequence = ++ch->seq_out, .request_id = ticket};
    uint8_t frame[XBUS_FRAME_HEADER_SIZE];
    size_t len = 0;
    if (xbus_frame_encode_version(&h, (uint16_t)ch->proto_ver, NULL, 0, NULL, 0,
                                  frame, sizeof frame, &len) == XBUS_FRAME_OK)
        (void)tx_append(ch, frame, len, 0, 0, NULL);
    if (!ch->tx_head) writer_release(ch);
}

static atomic_uint_fast64_t reconnects;
uint64_t xb_reconnect_count(void) { return atomic_load(&reconnects); }

xbus_code xb_client_reopen(const char *path, const char *name, int remaining_ms, xbus_channel **out) {
    if (!out) return XBUS_ERR_INVALID_ARG;
    *out = NULL;
    if (remaining_ms <= 0) return XBUS_ERR_TIMEOUT;
    if (remaining_ms > XB_OPEN_TIMEOUT_MS) remaining_ms = XB_OPEN_TIMEOUT_MS;
    xbus_code rc = xb_client_open_until(path, name, now_ms() + remaining_ms, out);
    if (rc == XBUS_OK) atomic_fetch_add(&reconnects, 1);
    return rc;
}


static int life_enter(xbus_channel *ch);
static void life_leave(xbus_channel *ch);
xbus_code xbus_module_ready(xbus_channel *ch) {
    uint8_t frame[XBUS_FRAME_HEADER_SIZE];
    xbus_frame_header h;
    size_t len = 0;
    xbus_code rc;
    if (!ch) return XBUS_ERR_INVALID_ARG;
    if (!life_enter(ch)) return XBUS_ERR_CLOSED;
    memset(&h, 0, sizeof(h));
    h.message_type = XBUS_FRAME_READY;
    rc = writer_acquire(ch, 0);
    if (rc != XBUS_OK) {
        life_leave(ch);
        return rc;
    }
    h.sequence = ++ch->seq_out;
    if (xbus_frame_encode(&h, NULL, 0, NULL, 0, frame, sizeof(frame), &len) != XBUS_FRAME_OK) {
        writer_release(ch);
        life_leave(ch);
        return XBUS_ERR_INTERNAL;
    }
    rc = xb_send_frame_dl(ch->fd, frame, len, XB_WRITE_DEADLINE_MS);
    writer_release(ch);
    life_leave(ch);
    return rc;
}

/* ---------------- 客户端收发 ---------------- */

/* 同一分片通常按低位槽号直接命中。不同分片或不同代际低位冲突时，
 * 只对完整票号匹配的槽执行 CAS，避免遍历过程中写入所有缓存行。 */
static unsigned paired_return(xbus_channel *ch, uint64_t ticket, int take) {
    if (!ticket) return 0;
    unsigned hint = atomic_load(&ch->return_hint[ticket & (XB_SHM_SLOTS - 1)]);
    for (unsigned n = 0; n < XB_SHM_SLOTS; ++n) {
        unsigned i = (hint + n) & (XB_SHM_SLOTS - 1);
        if (atomic_load(&ch->return_ticket[i]) != ticket) continue;
        if (!take) return i + 1;
        uint64_t expected = ticket;
        if (atomic_compare_exchange_strong(&ch->return_ticket[i], &expected, 0)) return i + 1;
    }
    return 0;
}

/* deadline 为 0 时使用内部默认写上限 (XB_WRITE_DEADLINE_MS)。 */
static xbus_code channel_send(xbus_channel *ch, xbus_message *m, long long deadline,
                              size_t generated_len, uint64_t schema, const xb_submission *async,
                              xbus_code *receipt) {
    uint8_t frame[XBUS_MAX_MESSAGE]; /* 栈上: 帧上限就是 64K, 不必每条消息 malloc */
    xbus_code rc;
    size_t len = 0;

    if (!ch || !m) return XBUS_ERR_INVALID_ARG;
    if (atomic_load(&ch->closed)) return XBUS_ERR_CLOSED;
    /* 普通可写消息在帧编码时复查。生成路径只借用本次调用的只读正文。 */
    const xb_field_view generated = {(const uint8_t *)m->body, generated_len};
    if (generated_len && (!m->body || (m->kind != XBUS_REQUEST && m->kind != XBUS_NOTIFY &&
                                       m->kind != XBUS_REPLY))) return XBUS_ERR_INVALID_ARG;

    switch (m->kind) {
        case XBUS_STREAM_OPEN:
        case XBUS_STREAM_WINDOW:
        case XBUS_STREAM_DATA:
        case XBUS_STREAM_CANCEL:
        case XBUS_STREAM_ERROR:
        case XBUS_STREAM_END:
            if (!(ch->peer_feat & XBUS_FEAT_STREAM)) return XBUS_ERR_NOT_SUPPORTED;
            break;
        case XBUS_PING: /* 心跳无寻址字段, 由 worker 循环发 */
            break;
        case XBUS_REPLY:
            if (m->req_id == 0) return XBUS_ERR_INVALID_ARG;
            break;
        case XBUS_REQUEST:
        case XBUS_NOTIFY:
            /* id 可选 + 名字兜底: 给了名字才校验名字; 名字与 id 都没有才是非法 */
            if (m->dst != NULL && (rc = validate_name(m->dst)) != XBUS_OK) return rc;
            if (m->op != NULL && (rc = validate_op(m->op)) != XBUS_OK) return rc;
            if (m->dst == NULL && m->dst_id == 0) return XBUS_ERR_INVALID_ARG;
            if (m->op == NULL && m->method_id == 0) return XBUS_ERR_INVALID_ARG;
            if (m->kind == XBUS_REQUEST) {
                /* 模块 handler 里 call 自己 = worker 自锁死, 直接拒绝 */
                /* 模块句柄不能主动发 REQUEST: 没有调用方等回复, 回复会被派发给 handler */
                if (ch->is_module) return XBUS_ERR_INVALID_STATE;
            } else {
                m->req_id = 0;
            }
            break;
        default:
            return XBUS_ERR_INVALID_ARG;
    }

    /* 单独 write 的发送上限仍为 30 秒，帧携带调用方给出的完整业务预算。 */
    const int initiating = m->kind == XBUS_REQUEST || (m->kind == XBUS_STREAM_OPEN && !ch->is_module);
    long long request_deadline = initiating && m->timeout_ms && m->timeout_ms != XB_TIMEOUT_INFINITE
                                   ? deadline : 0;
    if (!deadline && m->kind == XBUS_REQUEST && m->timeout_ms && m->timeout_ms != XB_TIMEOUT_INFINITE) {
        const long long start = now_ms();
        request_deadline = start + m->timeout_ms;
        deadline = m->timeout_ms < XB_WRITE_DEADLINE_MS ? request_deadline : start + XB_WRITE_DEADLINE_MS;
    }
    const int queued = async || receipt;
    if (queued) {
        if (deadline && now_ms() >= deadline) return XBUS_ERR_TIMEOUT;
        if (!tx_acquire(ch)) return XBUS_ERR_UNAVAILABLE;
    } else {
        rc = writer_acquire(ch, deadline);
        if (rc != XBUS_OK) return rc;
    }
    if (initiating) m->req_id = async ? async->ticket : ch->next_req++;
    /* 先填序号/源 id 再编码: 此前编码在前, 出站帧的 sequence 恒为 0 */
    m->sequence = ++ch->seq_out;
    if (m->src_id == 0) m->src_id = ch->self_mid;
    xb_frame_plan plan;
    rc = xb_frame_prepare(m, request_deadline, generated_len ? &generated : NULL, &plan);
    if (rc == XBUS_OK) {
        /* 仅协商后的模板请求携带结构提示。它不参与鉴权，Broker 仍然校验原文。 */
        if (schema && ch->shared_peer && (request_deadline || m->timeout_ms == XB_TIMEOUT_INFINITE) &&
            !m->operation_id &&
            generated_len && generated_len <= XB_SHM_BYTES && m->kind == XBUS_REQUEST) {
            plan.header.interface_id = (uint32_t)schema;
            plan.header.source_id = async ? async->origin : xb_hot_origin(ch->route_domain);
        }
        if (m->kind == XBUS_REPLY && ch->returns && plan.body_len &&
            (m->req_id & XB_RING_TAG) != XB_RING_TAG &&
            plan.body_len <= XB_SHM_BYTES) {
            /* 单写者；旧请求即使延迟完成，也不能覆盖已换代的回包。 */
            unsigned slot = paired_return(ch, m->req_id, 1);
            if (slot) {
                xb_shm_write(ch->returns, slot, m->req_id, m->body, plan.body_len);
                plan.len -= XBUS_FRAME_EXT_HEADER_SIZE + plan.body_len;
                plan.body_len = 0;
                plan.header.interface_id = slot;
            }
        }
        rc = xb_frame_write(&plan, (uint16_t)ch->proto_ver, frame, sizeof frame);
        len = plan.len;
    }
    /* Broker 转发时补充源/目标名和按编号解析出的 op。发送前决定是否分块，禁止投递后重试。 */
    if (rc == XBUS_OK && len > XBUS_MAX_MESSAGE - 3u * (XB_NAME_MAX + 4u) &&
        (ch->peer_feat & XBUS_FEAT_STREAM) && (m->kind == XBUS_REQUEST || m->kind == XBUS_REPLY)) {
        size_t routed = len + strlen(ch->name) + 4u;
        if (m->src && *m->src) routed -= strlen(m->src) + 4u;
        if (!m->dst || m->dst_id || m->kind == XBUS_REPLY) {
            if (m->dst && *m->dst) routed -= strlen(m->dst) + 4u;
            routed += XB_NAME_MAX + 4u;
        }
        if (m->method_id && !m->op) routed += XB_NAME_MAX + 4u;
        if (routed > XBUS_MAX_MESSAGE) rc = XBUS_ERR_TOO_LARGE;
    }
    if (queued) {
        if (rc == XBUS_OK) {
            uint64_t ticket = m->kind == XBUS_STREAM_ERROR ? 0 : m->req_id;
            rc = tx_append(ch, frame, len, deadline, ticket, receipt);
        }
        if (!ch->tx_head) writer_release(ch);
        return rc;
    }
    if (rc == XBUS_OK) {
        const long long left = deadline ? deadline - now_ms() : XB_WRITE_DEADLINE_MS;
#ifdef XB_STREAM_BENCH
        uint64_t begin = left > 0 ? xb_probe_start() : 0;
#endif
        rc = left <= 0 ? XBUS_ERR_TIMEOUT : xb_send_frame_dl(ch->fd, frame, len, (int)left);
#ifdef XB_STREAM_BENCH
        xb_probe_elapsed(XB_SEND_CALL, begin);
        if (rc == XBUS_OK && m->kind == XBUS_STREAM_DATA) xb_probe_event_count(XB_DATA_FRAMES);
        if (rc == XBUS_OK && m->kind == XBUS_STREAM_WINDOW) xb_probe_event_count(XB_WINDOW_FRAMES);
#endif
    }
    if (rc == XBUS_ERR_UNAVAILABLE || rc == XBUS_ERR_PROTOCOL) {
        /* 写失败 = 对端没了, 或帧只写出去一半 (流已毒化), 两种都不可恢复。
         * shutdown 让读侧立刻拿 EOF: 模块句柄的 worker 随之退出并置 peer_gone,
         * is_closed() 也就为真 —— 复用既有机制, 不新加"毒化"标志去碰
         * closed/destroyed/opening/close_requested 那四个原子量的契约。
         * 不 shutdown 的话, 调用方若忽略返回码继续用这个句柄, 对端会读到截断帧后永久失步。 */
        shutdown(ch->fd, SHUT_RDWR);
    }
    writer_release(ch);
    if (ch->is_module && !ch->forward_only && m->kind == XBUS_REPLY) xb_operation_complete(&ch->operations, m);
    return rc;
}


/* 调用方已取得独占读权。 */
xbus_code xb_channel_recv(xbus_channel *ch, xbus_message *out, int timeout_ms,
                           long long *deadline, const uint8_t **chunk) {
    if (chunk) *chunk = NULL;
    if (ch->ring_fd >= 0 && !ch->ring_remaining && ch->reader.used == ch->reader.len) {
        struct pollfd fds[] = {{ch->fd, POLLIN, 0}, {ch->ring_fd, POLLIN, 0}};
        int n = poll(fds, 2, timeout_ms);
        if (!n || (n < 0 && errno == EINTR)) return XBUS_ERR_TIMEOUT;
        if (n < 0) return XBUS_ERR_CLOSED;
        if ((fds[1].revents & POLLIN) && (!fds[0].revents || !ch->hot_batch)) {
            xb_ring_event ev;
            ssize_t got = recv(ch->ring_fd, &ev, sizeof ev, MSG_DONTWAIT);
            if (got != sizeof ev || (ev.ticket & XB_RING_TAG) != XB_RING_TAG ||
                !ev.count || ev.count > XB_RING_CAP || ev.ticket > UINT64_MAX - (ev.count - 1))
                return XBUS_ERR_PROTOCOL;
            ch->ring_next = ev.ticket;
            ch->ring_remaining = ev.count;
            ch->hot_batch = 1;
        } else ch->hot_batch = 0;
    }
    if (ch->ring_remaining) {
        --ch->ring_remaining;
        uint64_t id = ch->ring_next++;
        xbus_code rc = xb_ring_read(ch->shared, id, ch->name, out, deadline);
        if (rc == XBUS_OK && ch->returns) {
            _Atomic uint64_t *slot = &ch->return_ticket[XB_SHM_SLOTS + (id & 63)];
            uint64_t old = atomic_load(slot);
            while (old != UINT64_MAX && !atomic_compare_exchange_weak(slot, &old, id)) {}
        }
        return rc;
    }
    const uint8_t *frame = NULL;
    size_t frame_len = 0;
    const xbus_code rc = xb_reader_read_frame(&ch->reader, &frame, &frame_len, timeout_ms);
    if (rc != XBUS_OK) return rc;
    /* 帧版本必须等于本连接协商值 (解码层只卡范围) */
    if (frame_len >= 6 && ((uint16_t)((frame[4] << 8) | frame[5])) != (uint16_t)ch->proto_ver) {
        return XBUS_ERR_PROTOCOL;
    }
    xb_indexed_frame indexed;
    if (xb_frame_index(frame, frame_len, &indexed) != XBUS_FRAME_OK) return XBUS_ERR_PROTOCOL;
    xbus_code decoded = xb_frame_unpack_stream(&indexed, out, deadline, chunk);
    if (decoded == XBUS_OK && ch->ring_fd >= 0 && out->kind == XBUS_PONG &&
        indexed.view.header.interface_id == XB_RING_WAKE) {
        uint64_t id = out->req_id;
        unsigned count = out->method_id;
        xbus_message_free(out);
        if ((id & XB_RING_TAG) != XB_RING_TAG || !count || count > XB_RING_CAP ||
            id > UINT64_MAX - (count - 1)) return XBUS_ERR_PROTOCOL;
        ch->ring_next = id;
        ch->ring_remaining = count;
        return xb_channel_recv(ch, out, 0, deadline, chunk);
    }
    if (decoded == XBUS_OK && ch->shared && out->kind == XBUS_REQUEST &&
        indexed.view.header.interface_id) {
        if (indexed.view.header.interface_id > XB_SHM_SLOTS) {
            xbus_message_free(out);
            return XBUS_ERR_PROTOCOL;
        }
        decoded = xb_shm_read(ch->shared, indexed.view.header.interface_id, out);
        if (decoded != XBUS_OK) xbus_message_free(out);
        else if (ch->returns) {
            unsigned i = indexed.view.header.interface_id - 1;
            atomic_store(&ch->return_ticket[i], out->req_id);
            atomic_store(&ch->return_hint[out->req_id & (XB_SHM_SLOTS - 1)], (unsigned char)i);
        }
    }
    return decoded;
}

#define LIFE_CLOSED (1u << 31)
static int life_enter(xbus_channel *ch) {
    unsigned refs = atomic_load(&ch->active_ops);
    do {
        if (refs & LIFE_CLOSED) return 0;
    } while (!atomic_compare_exchange_weak(&ch->active_ops, &refs, refs + 1));
    return 1;
}

static void life_leave(xbus_channel *ch) {
    atomic_fetch_sub_explicit(&ch->active_ops, 1, memory_order_release);
}

void xb_json_pool_borrow(xbus_channel *ch, const xb_json_query *query) {
    if (!ch || !query || !query->name || !query->plan || !query->create || !query->out) return;
    if (!life_enter(ch)) return;
    xb_hot_pool_borrow(ch, query);
    life_leave(ch);
}

int xb_take_wire_barrier(xbus_channel *ch) {
    return atomic_exchange(&ch->wire_barrier, 0);
}

xbus_code xb_ticket_open_bulk(xbus_channel *ch, const xb_submission *s) {
    long long left = s->deadline - xb_now_ms();
    if (left <= 0) return XBUS_ERR_TIMEOUT;
    xbus_message open = {.kind = XBUS_STREAM_OPEN, .dst = (char *)s->module, .op = (char *)s->op,
        .timeout_ms = s->deadline == INT64_MAX ? XB_TIMEOUT_INFINITE : (uint32_t)left, .stream_value = (uint32_t)s->length,
        .operation_id = (char *)s->operation_id};
    return channel_send(ch, &open, s->deadline == INT64_MAX ? 0 : s->deadline, 0, 0, s, NULL);
}

xbus_code xb_submit_frame(xbus_channel *ch, const xb_submission *s) {
    long long left = s->deadline - xb_now_ms();
    if (left <= 0) return XBUS_ERR_TIMEOUT;
    xbus_message req = {.kind = XBUS_REQUEST, .dst = (char *)s->module, .op = (char *)s->op,
        .body = (char *)s->body, .timeout_ms = s->deadline == INT64_MAX ? XB_TIMEOUT_INFINITE : (uint32_t)left};
    req.operation_id = (char *)s->operation_id;
    return channel_send(ch, &req, s->deadline == INT64_MAX ? 0 : s->deadline, s->length, s->schema, s, NULL);
}

xbus_code xb_tx_part(xbus_channel *ch, xbus_message *m, long long deadline) {
    const xb_submission part = {.ticket = m->req_id};
    return channel_send(ch, m, deadline, 0, 0, &part, NULL);
}

xbus_code xb_tx_notify(xbus_channel *ch, xbus_message *m, size_t len, xbus_code *receipt) {
    if (ch->hot) atomic_store(&ch->wire_barrier, 1);
    return channel_send(ch, m, 0, len, 0, NULL, receipt);
}

xbus_code xb_channel_send(xbus_channel *ch, xbus_message *m, long long deadline) {
    return channel_send(ch, m, deadline, 0, 0, NULL, NULL);
}

xbus_code xbus_channel_write(xbus_channel *ch, xbus_message *m) {
    return xb_channel_write_json(ch, m, 0);
}

xbus_code xb_channel_write_json(xbus_channel *ch, xbus_message *m, size_t generated_len) {
    xbus_code rc;
    if (!ch || !m) return XBUS_ERR_INVALID_ARG;
    if (!life_enter(ch)) return XBUS_ERR_CLOSED;
    if (m->kind == XBUS_REPLY && xb_hot_reply(ch, m, generated_len, &rc)) {
        life_leave(ch);
        return rc;
    }
    if (m->kind == XBUS_REPLY && ch->returns && ch->ring_fd >= 0 &&
        (m->req_id & XB_RING_TAG) == XB_RING_TAG) {
        size_t len = generated_len ? generated_len : m->body ? strlen(m->body) : 0;
        unsigned i = XB_SHM_SLOTS + (m->req_id & 63);
        uint64_t id = m->req_id;
        if (len <= XB_SHM_BYTES && (generated_len || xb_body_is_json(m->body)) &&
            atomic_compare_exchange_strong(&ch->return_ticket[i], &id, UINT64_MAX)) {
            if (len) xb_shm_write(ch->returns, i + 1, id, m->body, len);
            xb_ring_event ev = {id, len ? i + 1 : 0, m->error_code};
            int sent = xb_ring_send(ch->ring_fd, &ev);
            atomic_store(&ch->return_ticket[i], 0);
            if (sent) { life_leave(ch); return XBUS_OK; }
        }
    }
    if (!ch->is_module && ch->hot) atomic_store(&ch->wire_barrier, 1);
    rc = channel_send(ch, m, 0, generated_len, 0, NULL, NULL); /* 0 = 取内部默认写上限 */
    if (rc == XBUS_ERR_TOO_LARGE && ch->is_module && m->kind == XBUS_REPLY) {
        if (!ch->forward_only && (ch->peer_feat & XBUS_FEAT_STREAM))
            rc = xb_stream_reply(ch, m);
        if (rc != XBUS_OK) {
            xbus_message error = {.kind = XBUS_REPLY, .req_id = m->req_id, .error_code = rc};
            (void)xb_channel_send(ch, &error, 0);
        }
    }
    life_leave(ch);
    return rc;
}

xbus_code xbus_channel_read(xbus_channel *ch, xbus_message *out, int timeout_ms) {
    return channel_read(ch, out, timeout_ms, NULL, NULL, NULL);
}

static xbus_code channel_read(xbus_channel *ch, xbus_message *out, int timeout_ms,
                              long long *deadline, int *handled_stream, int *more) {
    xbus_code rc;
    if (!ch || !out) return XBUS_ERR_INVALID_ARG;
    if (!life_enter(ch)) return XBUS_ERR_CLOSED;
    xbus_message_free(out);
    /* worker 只在独占读权时使用 DATA 正文。公开 read 始终返回独立副本。 */
    if (atomic_exchange(&ch->reading, 1)) {
        rc = XBUS_ERR_INVALID_STATE;
    } else {
        const uint8_t *chunk = NULL;
        rc = xb_channel_recv(ch, out, timeout_ms, deadline, handled_stream ? &chunk : NULL);
        if (more && rc == XBUS_OK && out->kind == XBUS_REQUEST && ch->reader.len > ch->reader.used) {
            const xb_reader *r = &ch->reader;
            size_t size;
            *more = xb_parse_frame((const uint8_t *)r->buf + r->used, r->len - r->used, &size) == XB_PARSE_READY;
        }
        /* 只有借用正文时才保留读权，处理 OPEN、WINDOW 等前先归还读权。 */
        if (!chunk) atomic_store(&ch->reading, 0);
        if (rc == XBUS_OK && handled_stream) {
            if (ch->hb_interval_ms > 0) ch->hb_last_alive_ms = now_ms();
            if (out->kind >= XBUS_STREAM_OPEN)
                *handled_stream = xb_stream_dispatch(ch, out, deadline, chunk);
        }
        if (chunk) atomic_store(&ch->reading, 0);
    }
    life_leave(ch);
    return rc;
}

static xbus_code channel_call_impl(xbus_channel *ch, xbus_message *req, int timeout_ms,
                                  xbus_message *reply, size_t generated_len, uint64_t template_id) {
    uint64_t want;
    long long deadline;
    xbus_code rc;

    if (!ch || !req || !reply) return XBUS_ERR_INVALID_ARG;
    if (req->kind != XBUS_REQUEST) return XBUS_ERR_INVALID_ARG;
    if (ch->is_module) return XBUS_ERR_INVALID_STATE;
    /* 守卫必须先于发送: 反过来第二个并发 call 会先把 REQUEST 写上线 (模块真的执行
     * 了 op), 才被告知 INVALID_STATE, 副作用已经发生且其 reply 被第一个 call 丢弃 */
    if (atomic_exchange(&ch->reading, 1)) return XBUS_ERR_INVALID_STATE;
    /* deadline 必须在发送**之前**算: 此前它在 write 之后才算, 写阶段吃掉的时间完全
     * 不计入预算 —— 对端"活着但不读"时 send 无限阻塞, timeout_ms 形同虚设, 整个 call
     * 永久挂住 (网关 worker / join 池线程随之永久损失)。现在写与等回复共用一份端到端预算。
     * 外层 xbus_channel_call 已持有 life 引用, 这里直接调 impl, 不再套一层 write。 */
    deadline = timeout_ms < 0 ? 0 : now_ms() + timeout_ms;
    /* 把声明的预算随请求送上线 (TIMEOUT_MS TLV): broker 用它决定这条配对活多久。
     * 不送的话 broker 只看到 0, 退回固定兜底时限, 长任务的回复会在配对被回收后到达
     * 而被丢弃 —— 调用方等满自己的预算拿到假超时。网关与 join 本来就显式设了这个字段,
     * 裸 call 此前漏了, 这里补齐, 让所有调用方的 timeout_ms 都说话算数。
     * timeout_ms < 0 (无限等) 送哨兵, 否则 broker 仍按兜底时限回收, 长任务照样假超时。
     * timeout_ms == 0 不覆盖字段: 协议里 0 就是"未携带", 无法表达"立即放弃" (已知限制)。 */
    if (timeout_ms > 0) {
        req->timeout_ms = (uint32_t)timeout_ms;
    } else if (timeout_ms < 0) {
        req->timeout_ms = XB_TIMEOUT_INFINITE;
    }
    /* 先前单向写可能仍在 Broker 中排队；先完成一次正常往返再恢复直投。 */
    if (ch->hot && !atomic_exchange(&ch->wire_barrier, 0) && template_id &&
        !req->dst_id && !req->method_id &&
        xb_hot_call(ch, req, reply, generated_len, template_id, deadline, &rc)) {
        atomic_store(&ch->reading, 0);
        return rc;
    }
    rc = channel_send(ch, req, timeout_ms > 0 ? deadline : 0, generated_len, template_id, NULL, NULL);
    if (rc == XBUS_ERR_TOO_LARGE && (ch->peer_feat & XBUS_FEAT_STREAM) &&
        (!req->dst || strcmp(req->dst, "bus") != 0)) {
        xbus_message early = {0};
        rc = xb_stream_upload(ch, req, deadline, &early);
        if (early.kind == XBUS_REPLY) {
            /* 路由失败仍是一次成功收到的错误回复，和普通 RPC 的返回约定相同。 */
            xbus_message_free(reply);
            *reply = early;
            atomic_store(&ch->reading, 0);
            return XBUS_OK;
        }
    }
    if (rc != XBUS_OK) {
        atomic_store(&ch->reading, 0);
        return rc;
    }
    want = req->req_id; /* 由独占写者分配 */

    /* 整个 call 独占读权，若只在单次 read 时声明读权, 两次 read 之间别的 call 能插进来,
     * 把本次的 reply 当"非它的"丢弃, 双方最后都超时 —— 静默错乱。 */
    for (;;) {
        xbus_message tmp;
        int left;
        xbus_message_init(&tmp);
        if (timeout_ms < 0) {
            left = -1;
        } else {
            left = (int)(deadline - now_ms());
            if (left <= 0) {
                xbus_message_free(&tmp);
                atomic_store(&ch->reading, 0);
                return XBUS_ERR_TIMEOUT;
            }
        }
        rc = xb_channel_recv(ch, &tmp, left, NULL, NULL);
        if (rc != XBUS_OK) {
            xbus_message_free(&tmp);
            atomic_store(&ch->reading, 0);
            return rc;
        }
        if (tmp.kind == XBUS_STREAM_OPEN && tmp.req_id != want)
            xb_stream_reject(ch, tmp.req_id, XBUS_ERR_TIMEOUT);
        if (tmp.req_id == want && tmp.kind == XBUS_STREAM_OPEN)
            rc = xb_stream_download(ch, &tmp, deadline);
        if (tmp.req_id == want && tmp.kind == XBUS_STREAM_ERROR)
            rc = (xbus_code)tmp.error_code;
        if (rc != XBUS_OK) {
            xbus_message_free(&tmp);
            atomic_store(&ch->reading, 0);
            return rc;
        }
        if (tmp.kind == XBUS_REPLY && tmp.req_id == want) {
            atomic_store(&ch->reading, 0);
            xbus_message_free(reply);
            *reply = tmp; /* 所有权转移 */
            return XBUS_OK;
        }
        xbus_message_free(&tmp); /* 单读者约定: 非本次请求的 reply/notify 丢弃 */
    }
}


int xbus_channel_fd(const xbus_channel *ch) {
    int fd;
    if (!ch) return -1;
    /* 与 is_closed 同理: 读取期间计入生命周期, 否则 close 可能在读取当中 free 句柄。
     * 返回值在返回后仍可能失效 (外部事件循环自担), 但读取本身不再是 UAF 窗口。 */
    if (!life_enter((xbus_channel *)ch)) return -1;
    fd = ch->fd;
    life_leave((xbus_channel *)ch);
    return fd;
}

/* 整个 call 期间持有一个在途操作: close 不能只在两次 read 之间把句柄释放掉 */



xbus_code xbus_channel_call(xbus_channel *ch, xbus_message *req, int timeout_ms,
                            xbus_message *reply) {
    return xb_channel_call_json(ch, req, timeout_ms, reply, 0, 0);
}

xbus_code xb_channel_call_json(xbus_channel *ch, xbus_message *req, int timeout_ms,
                               xbus_message *reply, size_t generated_len, uint64_t template_id) {
    xbus_code rc;
    if (!ch || !req || !reply) return XBUS_ERR_INVALID_ARG;
    /* 入口清空: 失败时调用方不会读到上一次的 reply 内容 */
    xbus_message_free(reply);
    xbus_message_init(reply);
    if (!life_enter(ch)) return XBUS_ERR_CLOSED;
    rc = channel_call_impl(ch, req, timeout_ms, reply, generated_len, template_id);
    if (ch->hot && rc != XBUS_OK) atomic_store(&ch->wire_barrier, 1);
    life_leave(ch);
    return rc;
}

void xbus_channel_close(xbus_channel *ch) {
    if (!ch) return;
    /* worker 自调 close 是空操作, 必须先于 destroyed 判定: 反过来它会消费掉 destroyed,
     * 之后 owner 的真 close 被幂等守卫吞掉, 通道永远不释放 (fd/线程全漏) */
    if (xb_stream_is_worker(ch) || (ch->worker_started && pthread_equal(pthread_self(), ch->worker))) return;
    pthread_mutex_lock(&ch->life_mtx);
    if (atomic_load(&ch->opening)) {
        /* on_ready 收尾还没跑完, 句柄归 open 路径所有: 此刻 teardown 会让 open 路径
         * 摸已释放内存 (on_ready 里 abort 式 close 是合法用法)。只登记请求,
         * 由 xbus_module_open 收尾时执行真 teardown。检查与登记同持 life_mtx,
         * 与收尾段串行: 见 opening=1 则收尾段尚未开始, 登记必被其复查看见。 */
        atomic_store(&ch->close_requested, 1);
        pthread_mutex_unlock(&ch->life_mtx);
        return;
    }
    pthread_mutex_unlock(&ch->life_mtx);
    /* 仅保护存活对象上的并发 close; 本函数 free 后句柄指针立即失效,
     * 二次 close 必须用 xbus_channel_close_safe, 普通 close 不得重复调。 */
    if (atomic_exchange(&ch->destroyed, 1)) return;
    pthread_mutex_lock(&ch->life_mtx);
    if (atomic_load(&ch->closed)) { pthread_mutex_unlock(&ch->life_mtx); return; }
    atomic_fetch_or(&ch->active_ops, LIFE_CLOSED);
    atomic_store(&ch->closed, 1);
    pthread_mutex_lock(&ch->wlock);
    pthread_cond_broadcast(&ch->writable);
    pthread_mutex_unlock(&ch->wlock);
    pthread_mutex_lock(&ch->reg_mtx);
    ch->reg_done = 1;
    ch->reg_err = XBUS_ERR_CLOSED;
    pthread_cond_broadcast(&ch->reg_cond);
    pthread_mutex_unlock(&ch->reg_mtx);
    pthread_mutex_unlock(&ch->life_mtx);
    pthread_mutex_lock(&ch->ready_mtx);
    ch->ready = 1;
    pthread_cond_broadcast(&ch->ready_cond);
    pthread_mutex_unlock(&ch->ready_mtx);
    xb_hot_finish(ch);
    xb_hot_disconnect(ch);
    if (ch->fd >= 0) shutdown(ch->fd, SHUT_RDWR);
    const struct timespec pause = {0, 50000};
    while (atomic_load(&ch->active_ops) != LIFE_CLOSED) nanosleep(&pause, NULL);
    if (ch->worker_started) {
        pthread_join(ch->worker, NULL);
        ch->worker_started = 0;
    }
    pthread_mutex_lock(&ch->stream_lock);
    while (ch->stream_count > 0) pthread_cond_wait(&ch->stream_done, &ch->stream_lock);
    pthread_mutex_unlock(&ch->stream_lock);
    channel_fire_disconnect(ch);
    if (ch->fd >= 0) close(ch->fd);
    if (ch->reader.received_plus_one) close(ch->reader.received_plus_one - 1);
    xb_shm_free(ch->shared);
    xb_shm_free(ch->returns);
    xb_hot_close(ch);
    if (ch->ring_fd >= 0) close(ch->ring_fd);
    if (ch->reader.event_plus_one) close(ch->reader.event_plus_one - 1);
    pthread_cond_destroy(&ch->writable);
    pthread_mutex_destroy(&ch->wlock);
    pthread_mutex_destroy(&ch->life_mtx);
    pthread_mutex_destroy(&ch->ready_mtx);
    pthread_cond_destroy(&ch->ready_cond);
    pthread_mutex_destroy(&ch->reg_mtx);
    pthread_cond_destroy(&ch->reg_cond);
    xb_operation_clear(&ch->operations);
    pthread_mutex_destroy(&ch->stream_lock);
    pthread_cond_destroy(&ch->stream_done);
    pthread_mutex_destroy(&ch->operations.mu);
    free(ch);
}

static xbus_code register_impl(xbus_channel *ch, uint32_t verbs, const char *const *ops,
                               int op_count, int timeout_ms) {
    enum {
        REG_PAYLOAD_CAP = XBUS_FRAME_TLV_HEADER_SIZE + 8u +
                          XB_OPS_MAX * (XBUS_FRAME_TLV_HEADER_SIZE + XB_NAME_MAX),
        REG_FRAME_CAP = XBUS_FRAME_HEADER_SIZE + REG_PAYLOAD_CAP
    };
    uint8_t payload[REG_PAYLOAD_CAP];
    uint8_t frame[REG_FRAME_CAP];
    uint8_t vb[8];
    size_t used = 0;
    size_t flen = 0;
    uint64_t id;
    long long deadline;
    int i;
    int err = 0;
    xbus_code rc;
    xbus_frame_header h;

    if (xb_module_contract_validate(verbs, ops, op_count) != XBUS_OK)
        return XBUS_ERR_INVALID_ARG;
    if ((ch->peer_feat & XBUS_FEAT_MID_REGISTER) == 0) {
        /* 老 broker 无 REGISTER 能力: 干净报错, 不发它理解不了的帧 */
        return XBUS_ERR_NOT_SUPPORTED;
    }
    for (i = 0; i < 8; ++i) vb[i] = (uint8_t)((uint64_t)verbs >> (56 - 8 * i));
    if (xbus_frame_tlv_append(payload, sizeof(payload), &used, XB_FIELD_VERBS, vb, 8) !=
        XBUS_FRAME_OK) {
        return XBUS_ERR_TOO_LARGE;
    }
    if (ops != NULL && op_count == 0) {
        /* 显式清表: 单个空 OPS TLV; 与 ops==NULL (保持原表) 区分 */
        /* 帧层枚举与 xbus_code 两套, 用 int 接再翻译, 不混比 (ERR_ARG 不能误报 TOO_LARGE) */
        const int frc = xbus_frame_tlv_append(payload, sizeof(payload), &used, XB_FIELD_OPS, "", 0);
        if (frc != XBUS_FRAME_OK)
            return frc == XBUS_FRAME_ERR_SIZE ? XBUS_ERR_TOO_LARGE : XBUS_ERR_INVALID_ARG;
    }
    for (i = 0; i < op_count; ++i) {
        size_t olen = ops != NULL && ops[i] != NULL ? strlen(ops[i]) : 0;
        if (olen == 0 || olen > XB_NAME_MAX) return XBUS_ERR_INVALID_ARG;
        const int frc = xbus_frame_tlv_append(payload, sizeof(payload), &used, XB_FIELD_OPS, ops[i], olen);
        if (frc != XBUS_FRAME_OK)
            return frc == XBUS_FRAME_ERR_SIZE ? XBUS_ERR_TOO_LARGE : XBUS_ERR_INVALID_ARG;
    }

    deadline = timeout_ms < 0 ? 0 : now_ms() + timeout_ms;
    rc = writer_acquire(ch, timeout_ms > 0 ? deadline : 0);
    if (rc != XBUS_OK) return rc;
    id = ch->next_req++;

    /* 先占等待槽再发帧。反过来会有两种竞态: ack 早于 wait_id 到达被 worker 丢弃;
     * 或并发第二次调用在"帧已上链"之后才被守卫拒绝, 留下半生效的注册。
     * on_ready 期间 worker 尚未开始读, ack 无人投递, 同样必须拒。 */
    pthread_mutex_lock(&ch->reg_mtx);
    if (atomic_load(&ch->in_on_ready) || (ch->reg_wait_id != 0 && !ch->reg_done)) {
        pthread_mutex_unlock(&ch->reg_mtx);
        writer_release(ch);
        return XBUS_ERR_INVALID_STATE;
    }
    ch->reg_wait_id = id;
    ch->reg_done = 0;
    ch->reg_err = 0;
    pthread_mutex_unlock(&ch->reg_mtx);

    memset(&h, 0, sizeof(h));
    h.message_type = XBUS_FRAME_REGISTER;
    h.request_id = id;
    h.source_id = ch->self_mid;
    h.sequence = ++ch->seq_out;
    {
        /* 帧层枚举与 xbus_code 是两套: 除 0 之外数值不共用。不翻译就把 -4 之类
         * 穿给调用方, 会被读成 CLOSED/TIMEOUT 等无关错误 (bump 版本常量即爆) */
        int frc = xbus_frame_encode_version(&h, (uint16_t)ch->proto_ver, NULL, 0, payload,
                                            used, frame, sizeof(frame), &flen);
        if (frc == XBUS_FRAME_OK) {
            long long left = timeout_ms > 0 ? deadline - now_ms() : XB_WRITE_DEADLINE_MS;
            if (left <= 0) rc = XBUS_ERR_TIMEOUT;
            else {
                rc = xb_send_frame_dl(ch->fd, frame, flen, (int)left);
                if (rc != XBUS_OK) shutdown(ch->fd, SHUT_RDWR);
            }
        } else {
            rc = frc == XBUS_FRAME_ERR_SIZE ? XBUS_ERR_TOO_LARGE : XBUS_ERR_PROTOCOL;
        }
    }
    writer_release(ch);
    if (rc != XBUS_OK) {
        pthread_mutex_lock(&ch->reg_mtx);
        if (ch->reg_wait_id == id) ch->reg_wait_id = 0;
        pthread_mutex_unlock(&ch->reg_mtx);
        return rc;
    }

    pthread_mutex_lock(&ch->reg_mtx);
    while (!ch->reg_done) {
        struct timespec ts;
        long long left;
        if (timeout_ms < 0) {
            pthread_cond_wait(&ch->reg_cond, &ch->reg_mtx);
            continue;
        }
        left = deadline - now_ms();
        if (left <= 0) break;
        clock_gettime(CLOCK_REALTIME, &ts);
        ts.tv_sec += (time_t)(left / 1000);
        ts.tv_nsec += (long)(left % 1000) * 1000000L;
        if (ts.tv_nsec >= 1000000000L) {
            ts.tv_sec++;
            ts.tv_nsec -= 1000000000L;
        }
        pthread_cond_timedwait(&ch->reg_cond, &ch->reg_mtx, &ts);
    }
    if (!ch->reg_done) {
        err = XBUS_ERR_TIMEOUT;
        ch->reg_wait_id = 0; /* 迟到的 ack 不再唤醒本次等待 */
    } else {
        err = ch->reg_err;
    }
    pthread_mutex_unlock(&ch->reg_mtx);
    return (xbus_code)err;
}

xbus_code xbus_channel_register(xbus_channel *ch, uint32_t verbs, const char *const *ops,
                                int op_count, int timeout_ms) {
    xbus_code rc;
    if (ch == NULL) return XBUS_ERR_INVALID_ARG;
    if (op_count < 0 || op_count > XB_OPS_MAX) return XBUS_ERR_INVALID_ARG;
    /* 生命周期计数必须在读任何 ch 字段之前进入: close 可能并发释放句柄 */
    if (!life_enter(ch)) return XBUS_ERR_CLOSED;
    if (ch->is_module == 0 || (ch->worker_started && pthread_equal(pthread_self(), ch->worker))) {
        life_leave(ch);
        return ch->is_module == 0 ? XBUS_ERR_INVALID_ARG : XBUS_ERR_INVALID_STATE;
    }
    rc = register_impl(ch, verbs, ops, op_count, timeout_ms);
    life_leave(ch);
    return rc;
}

uint32_t xbus_channel_module_id(const xbus_channel *ch) {
    uint32_t mid;
    if (!ch) return 0;
    if (!life_enter((xbus_channel *)ch)) return 0;
    mid = ch->self_mid;
    life_leave((xbus_channel *)ch);
    return mid;
}

uint32_t xbus_channel_peer_features(const xbus_channel *ch) {
    uint32_t f;
    if (!ch) return 0;
    if (!life_enter((xbus_channel *)ch)) return 0;
    f = ch->peer_feat;
    life_leave((xbus_channel *)ch);
    return f;
}

int xbus_channel_peer_gone(const xbus_channel *ch) {
    int gone;
    if (!ch) return 1; /* 空句柄当然"已 gone" */
    /* 与 is_closed 同理: 读取期间计入生命周期, 否则并发 close 可能在读取当中 free 句柄 */
    if (!life_enter((xbus_channel *)ch)) return 1;
    gone = atomic_load(&ch->peer_gone);
    life_leave((xbus_channel *)ch);
    return gone;
}


int xbus_channel_is_closed(const xbus_channel *ch) {
    struct pollfd pfd;
    int result = 0;
    if (!ch) return 1;
    /* 所有 ch 读取都必须在 life 计数内: 此前 closed/peer_gone/fd 的前置检查在 life_enter
     * 之前, 并发 close 可在"检查→计数"之间完成 free -> UAF (fd/module_id/peer_features/
     * peer_gone 都已是这个写法, 这里补齐)。life_enter 失败 (已 closed) 时 close 还在等
     * active_ops 归零, 对象尚未释放, 直接返回安全。life 计数是并发守卫而非逻辑状态,
     * 故在 const 句柄上 cast 掉 const。 */
    if (!life_enter((xbus_channel *)ch)) return 1;
    /* peer_gone: 模块句柄的 worker 已因对端断开而退出。此时 socket 可能还"半开着"
     * (下面的 poll+MSG_PEEK 未必判得出来), 但句柄在逻辑上已经不可用了, 直接给结论。 */
    if (atomic_load(&ch->closed) || atomic_load(&ch->peer_gone) || ch->fd < 0) {
        life_leave((xbus_channel *)ch);
        return 1;
    }
    pfd.fd = ch->fd;
    pfd.events = POLLIN;
    pfd.revents = 0;
    if (poll(&pfd, 1, 0) <= 0) {
        life_leave((xbus_channel *)ch);
        return 0;
    }
    if (pfd.revents & (POLLERR | POLLNVAL)) result = 1;
    if (result == 0 && (pfd.revents & (POLLIN | POLLHUP))) {
        char c;
        ssize_t n = recv(ch->fd, &c, 1, MSG_PEEK | MSG_DONTWAIT);
        if (n == 0) result = 1;
        else if (n < 0 && errno != EAGAIN && errno != EWOULDBLOCK) result = 1;
    }
    life_leave((xbus_channel *)ch);
    return result;
}

/* 返回的指针指向句柄内联数组, 只在句柄存活期间有效 (与 fd() 返回值同理): life 计数
 * 护得住"读取期间不被 free", 护不住返回后的指针使用 —— 调用方不得在并发 close 后继续读。
 * 要跨 close 保存名字请自行拷贝。 */
const char *xbus_channel_name(const xbus_channel *ch) { return ch ? ch->name : ""; }
