/* 本地流传输。Broker 只转发帧，JSON 拼装和字节流窗口均由端点维护。 */
#include "channel_internal.h"
#include "bus_local.h"
#ifdef XB_STREAM_BENCH
#include "stream_probe.h"
#endif

#include <errno.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <time.h>

#define WINDOW XBUS_STREAM_WINDOW_BYTES
#define BUFFER_LIMIT (64u * 1024u * 1024u)
static atomic_size_t buffered;

static void *buffer_alloc(size_t n) {
    size_t used = atomic_load(&buffered);
    do {
        if (n > BUFFER_LIMIT - used) return NULL;
    } while (!atomic_compare_exchange_weak(&buffered, &used, used + n));
    void *p = malloc(n);
    if (!p) atomic_fetch_sub(&buffered, n);
    return p;
}

static xbus_code part(xbus_channel *ch, uint64_t id, int kind, uint32_t value,
                      const void *data, uint32_t n, int error, long long deadline) {
    xbus_message m = {.kind = kind, .req_id = id, .stream_value = value,
                      .body = (char *)data, .chunk_len = n, .error_code = error};
    return xb_channel_send(ch, &m, deadline);
}

void xb_stream_reject(xbus_channel *ch, uint64_t id, int error) {
    /* 清理是尽力而为，不能再消耗一次完整业务预算。 */
    (void)part(ch, id, XBUS_STREAM_ERROR, 0, NULL, 0, error, xb_now_ms() + 10);
}

static xbus_code grant(xbus_channel *ch, uint64_t id, uint32_t n, long long deadline) {
    return part(ch, id, XBUS_STREAM_WINDOW, n, NULL, 0, 0, deadline);
}

/* 独占客户端读侧。只处理本次调用，跳过上次超时遗留的帧。 */
static xbus_code receive(xbus_channel *ch, uint64_t id, xbus_message *m, long long deadline,
                         const uint8_t **chunk) {
    for (;;) {
        long long left = deadline ? deadline - xb_now_ms() : -1;
        if (deadline && left <= 0) return XBUS_ERR_TIMEOUT;
        xbus_code rc = xb_channel_recv(ch, m, (int)left, NULL, chunk);
        if (rc != XBUS_OK) return rc;
        if (m->req_id == id) {
            if (m->kind == XBUS_STREAM_ERROR || m->kind == XBUS_REPLY)
                return m->error_code ? (xbus_code)m->error_code : XBUS_ERR_PROTOCOL;
            if (m->kind == XBUS_STREAM_CANCEL) return XBUS_ERR_CLOSED;
            return XBUS_OK;
        }
        if (m->kind == XBUS_STREAM_OPEN) xb_stream_reject(ch, m->req_id, XBUS_ERR_TIMEOUT);
        xbus_message_free(m);
    }
}

/* 自动分块仅用于已知长度的 RPC。请求 END 后仍保留同一个 request id 等待回复。 */
typedef struct xb_bulk {
    struct xb_bulk *next;
    xb_conn *peer; /* 共享环的调用端在宿主进程，窗口走模块连接。 */
    uint64_t id;
    long long deadline, idle;
    xbus_message meta;
    char *data;
    uint32_t total, pos, seq, credit;
    int sending, done, queued;
} xb_bulk;

void xb_bulk_release(xb_bulk *b) {
    if (!b) return;
    xbus_message_free(&b->meta);
    free(b->data);
    atomic_fetch_sub(&buffered, b->total + 1u);
    free(b);
}

static xbus_code bulk_part(xbus_channel *ch, xb_bulk *b, int kind, uint32_t value,
                           const char *data, uint32_t len) {
    xbus_message m = {.kind = kind, .req_id = b->id, .stream_value = value,
                      .body = (char *)data, .chunk_len = len};
    return b->queued ? xb_tx_part(ch, &m, b->deadline) : xb_channel_send(ch, &m, b->deadline);
}

static xbus_code bulk_grant(xbus_channel *ch, xb_bulk *b, uint32_t n) {
    if (!b->peer) return bulk_part(ch, b, XBUS_STREAM_WINDOW, n, NULL, 0);
    xbus_message m = {.kind = XBUS_STREAM_WINDOW, .req_id = b->id, .stream_value = n};
    return xb_conn_send_control_message(b->peer, &m);
}

static xbus_code bulk_pump(xbus_channel *ch, xb_bulk *b, const xbus_message *m,
                           const uint8_t *chunk) {
    b->idle = xb_now_ms() + XB_STREAM_IDLE_MS;
    if (b->sending) {
        if (m->kind != XBUS_STREAM_WINDOW || !m->stream_value || m->stream_value > WINDOW)
            return XBUS_ERR_PROTOCOL;
        uint32_t left = m->stream_value;
        while (left && b->pos < b->total) {
            uint32_t n = b->total - b->pos;
            if (n > left) n = left;
            if (n > XBUS_STREAM_CHUNK) n = XBUS_STREAM_CHUNK;
            xbus_code rc = bulk_part(ch, b, XBUS_STREAM_DATA, b->seq++, b->data + b->pos, n);
            if (rc != XBUS_OK) return rc;
            b->pos += n;
            left -= n;
        }
        if (b->pos < b->total) return XBUS_OK;
        b->done = 1;
        return bulk_part(ch, b, XBUS_STREAM_END, b->seq, NULL, 0);
    }
    if (m->stream_value != b->seq) return XBUS_ERR_PROTOCOL;
    if (m->kind == XBUS_STREAM_END) {
        if (b->pos != b->total || memchr(b->data, 0, b->total)) return XBUS_ERR_PROTOCOL;
        b->data[b->total] = 0;
        if (!xb_body_is_json(b->data)) return XBUS_ERR_PROTOCOL;
        b->done = 1;
        return XBUS_OK;
    }
    if (m->kind != XBUS_STREAM_DATA || m->chunk_len > b->total - b->pos || m->chunk_len > b->credit)
        return XBUS_ERR_PROTOCOL;
    memcpy(b->data + b->pos, chunk, m->chunk_len);
    ++b->seq;
    b->pos += m->chunk_len;
    b->credit -= m->chunk_len;
    if (b->credit <= WINDOW / 2 && b->total - b->pos > b->credit) {
        uint32_t n = WINDOW - b->credit;
        b->credit = WINDOW;
        return bulk_grant(ch, b, n);
    }
    return XBUS_OK;
}

/* 与帧 RPC 共享内存预算、窗口、序号及 JSON 校验。调用方在完成或撤销时释放。 */
static int bulk_receive(xb_conn *peer, xbus_channel *ch, xb_bulk **slot, const xbus_message *m,
                        long long deadline, const char **body, int *code) {
    xb_bulk *b = *slot;
    if (!b) {
        if (m->kind != XBUS_STREAM_OPEN || !m->stream_value) return XBUS_ERR_PROTOCOL;
        if (m->stream_value > XBUS_ASSEMBLY_MAX) return XBUS_ERR_TOO_LARGE;
        b = calloc(1, sizeof(*b));
        if (!b) return XBUS_ERR_INTERNAL;
        b->data = buffer_alloc(m->stream_value + 1u);
        if (!b->data) { free(b); return XBUS_ERR_UNAVAILABLE; }
        *slot = b;
        b->peer = peer;
        b->queued = !peer;
        b->deadline = deadline;
        b->id = m->req_id;
        b->total = m->stream_value;
        b->credit = WINDOW;
        b->meta.error_code = m->error_code;
        return bulk_grant(ch, b, WINDOW);
    }
    int rc = bulk_pump(ch, b, m, (const uint8_t *)m->body);
    if (rc == XBUS_OK && b->done) {
        *body = b->data;
        *code = b->meta.error_code;
    }
    return rc;
}

int xb_bulk_receive(xb_conn *peer, xb_bulk **slot, const xbus_message *m, const char **body, int *code) {
    return bulk_receive(peer, NULL, slot, m, 0, body, code);
}

/* 同一个连接上的多张票可以交错分块。只推进本票，不借用读循环吞掉其他回复。 */
xbus_code xb_ticket_upload(xbus_channel *ch, const xb_submission *s, xb_bulk **slot) {
    if (!s->length || s->length > XBUS_ASSEMBLY_MAX || *slot) return XBUS_ERR_TOO_LARGE;
    xb_bulk *b = calloc(1, sizeof(*b));
    if (!b) return XBUS_ERR_INTERNAL;
    b->data = buffer_alloc(s->length + 1);
    if (!b->data) { free(b); return XBUS_ERR_UNAVAILABLE; }
    memcpy(b->data, s->body, s->length + 1);
    b->total = (uint32_t)s->length;
    b->id = s->ticket;
    b->deadline = s->deadline == INT64_MAX ? 0 : s->deadline;
    b->sending = 1;
    b->queued = 1;
    xbus_code rc = xb_ticket_open_bulk(ch, s);
    if (rc != XBUS_OK) xb_bulk_release(b);
    else *slot = b;
    return rc;
}

int xb_ticket_bulk(xbus_channel *ch, xb_bulk **slot, const xbus_message *m, long long deadline,
                   const char **body, int *code) {
    xb_bulk *b = *slot;
    if (b && b->id != m->req_id) return XBUS_ERR_PROTOCOL;
    if (!b || !b->sending) return bulk_receive(NULL, ch, slot, m, deadline == INT64_MAX ? 0 : deadline, body, code);
    int rc = bulk_pump(ch, b, m, NULL);
    if (b->done) { xb_bulk_release(b); *slot = NULL; }
    return rc;
}

static xbus_code bulk_wait(xbus_channel *ch, xb_bulk *b, xbus_message *early) {
    xbus_code rc = b->sending ? XBUS_OK : grant(ch, b->id, WINDOW, b->deadline);
    while (rc == XBUS_OK && !b->done) {
        xbus_message m = {0};
        const uint8_t *chunk;
        rc = receive(ch, b->id, &m, b->deadline, &chunk);
        if (early && m.kind == XBUS_REPLY && m.req_id == b->id && m.error_code) {
            *early = m;
            return XBUS_OK;
        }
        if (rc == XBUS_OK) rc = bulk_pump(ch, b, &m, chunk);
        xbus_message_free(&m);
    }
    if (rc != XBUS_OK) xb_stream_reject(ch, b->id, rc);
    return rc;
}

xbus_code xb_stream_upload(xbus_channel *ch, xbus_message *req, long long deadline, xbus_message *early) {
    size_t n = req->body ? strlen(req->body) : 0;
    if (!n || n > XBUS_ASSEMBLY_MAX) return XBUS_ERR_TOO_LARGE;
    xbus_message open = *req;
    open.kind = XBUS_STREAM_OPEN;
    open.stream_value = (uint32_t)n;
    open.body = NULL;
    xbus_code rc = xb_channel_send(ch, &open, deadline);
    if (rc != XBUS_OK) return rc;
    req->req_id = open.req_id;
    xb_bulk b = {.id = open.req_id, .deadline = deadline, .sending = 1,
                 .data = req->body, .total = open.stream_value};
    return bulk_wait(ch, &b, early);
}

xbus_code xb_stream_download(xbus_channel *ch, xbus_message *m, long long deadline) {
    xb_bulk b = {.id = m->req_id, .deadline = deadline, .total = m->stream_value, .credit = WINDOW};
    if (!b.total || b.total > XBUS_ASSEMBLY_MAX) return XBUS_ERR_PROTOCOL;
    b.data = buffer_alloc(b.total + 1u);
    if (!b.data) {
        xb_stream_reject(ch, b.id, XBUS_ERR_UNAVAILABLE);
        return XBUS_ERR_UNAVAILABLE;
    }
    xbus_code rc = bulk_wait(ch, &b, NULL);
    if (rc == XBUS_OK) {
        m->kind = XBUS_REPLY;
        m->stream_value = 0;
        m->body = b.data;
    } else free(b.data);
    atomic_fetch_sub(&buffered, b.total + 1u);
    return rc;
}

/* 模块只有一个读者。延迟回复线程只负责登记，收到 WINDOW 后由 worker 推进。 */
static xb_bulk **bulk_find(xbus_channel *ch, uint64_t id) {
    xb_bulk **p = &ch->bulk;
    while (*p && (*p)->id != id) p = &(*p)->next;
    return p;
}

static xbus_code bulk_start(xbus_channel *ch, xbus_message *m, long long deadline, int sending) {
    size_t n = sending ? (m->body ? strlen(m->body) : 0) : m->stream_value;
    if (!n || n > XBUS_ASSEMBLY_MAX) return XBUS_ERR_TOO_LARGE;
    xb_bulk *b = calloc(1, sizeof(*b));
    if (!b) return XBUS_ERR_INTERNAL;
    b->data = buffer_alloc(n + 1);
    if (!b->data) {
        free(b);
        return XBUS_ERR_UNAVAILABLE;
    }
    b->id = m->req_id;
    b->total = (uint32_t)n;
    b->sending = sending;
    b->credit = WINDOW;
    b->deadline = deadline;
    b->idle = xb_now_ms() + XB_STREAM_IDLE_MS;
    xbus_message open = *m;
    if (sending) {
        memcpy(b->data, m->body, n + 1);
        open.kind = XBUS_STREAM_OPEN;
        open.stream_value = b->total;
        open.body = NULL;
    } else {
        b->meta = *m;
        *m = (xbus_message){0};
    }
    pthread_mutex_lock(&ch->stream_lock);
    xbus_code rc = XBUS_ERR_UNAVAILABLE;
    if (ch->stream_count < XB_MODULE_MAX_STREAMS && !*bulk_find(ch, b->id) &&
        !atomic_load(&ch->closed) && !atomic_load(&ch->peer_gone)) {
        rc = sending ? xb_channel_send(ch, &open, 0) : grant(ch, b->id, WINDOW, deadline);
        if (rc == XBUS_OK) {
            b->next = ch->bulk;
            ch->bulk = b;
            ++ch->stream_count;
        }
    }
    pthread_mutex_unlock(&ch->stream_lock);
    if (rc != XBUS_OK) xb_bulk_release(b);
    return rc;
}

xbus_code xb_stream_reply(xbus_channel *ch, xbus_message *m) {
    return bulk_start(ch, m, 0, 1);
}

void xb_stream_expire(xbus_channel *ch, long long now) {
    pthread_mutex_lock(&ch->stream_lock);
    xb_bulk **p = &ch->bulk;
    while (*p) {
        xb_bulk *b = *p;
        if (now < b->idle && (!b->deadline || now < b->deadline)) {
            p = &b->next;
            continue;
        }
        *p = b->next;
        --ch->stream_count;
        xb_stream_reject(ch, b->id, XBUS_ERR_TIMEOUT);
        xb_bulk_release(b);
    }
    pthread_mutex_unlock(&ch->stream_lock);
}

/* 双向流：每端一个固定接收环。只有业务实际读走数据后才返还窗口。
 * lock 保护环、序号和终态，持锁期间不写 socket。 */
struct xbus_stream {
    xbus_channel *ch;
    struct xbus_stream *next;
    uint64_t id;
    pthread_mutex_t lock;
    pthread_cond_t readable, writable;
    int sending_data;
    long long grant_due; /* 非零时由本流 DATA 写者返还 consumed，保留最早截止时间。 */
    uint32_t credit, tx_seq, rx_seq, head, used, consumed;
    unsigned char *ring;
    int local_end, remote_end, error, client;
    pthread_t pump;
    xbus_message open;
};

static xbus_stream *stream_new(xbus_channel *ch, uint64_t id) {
    xbus_stream *s = calloc(1, sizeof(*s));
    if (!s) return NULL;
    s->ring = buffer_alloc(WINDOW);
    if (!s->ring) { free(s); return NULL; }
    s->ch = ch;
    s->id = id;
    if (pthread_mutex_init(&s->lock, NULL)) goto fail;
    if (pthread_cond_init(&s->readable, NULL)) goto fail_lock;
    if (pthread_cond_init(&s->writable, NULL)) goto fail_readable;
    return s;

fail_readable:
    pthread_cond_destroy(&s->readable);
fail_lock:
    pthread_mutex_destroy(&s->lock);
fail:
    free(s->ring);
    atomic_fetch_sub(&buffered, WINDOW);
    free(s);
    return NULL;
}

static void stream_free(xbus_stream *s) {
    pthread_cond_destroy(&s->writable);
    pthread_cond_destroy(&s->readable);
    pthread_mutex_destroy(&s->lock);
    xbus_message_free(&s->open);
    free(s->ring);
    atomic_fetch_sub(&buffered, WINDOW);
    free(s);
}

/* 每条流允许一个读者和一个写者。终态错误需要唤醒两个方向。 */
static void wake_both(xbus_stream *s) {
    pthread_cond_broadcast(&s->readable);
    pthread_cond_broadcast(&s->writable);
}

static int stream_fail(xbus_stream *s, int error) {
    pthread_mutex_lock(&s->lock);
    int changed = !s->error && !(s->local_end && s->remote_end);
    if (changed) s->error = error;
    wake_both(s);
    pthread_mutex_unlock(&s->lock);
    return changed;
}

static void feed(xbus_stream *s, const xbus_message *m, const uint8_t *chunk) {
    pthread_mutex_lock(&s->lock);
    int bad = 0;
    if (s->error) goto done;
    switch (m->kind) {
    case XBUS_STREAM_WINDOW:
        if (m->stream_value > WINDOW - s->credit) bad = 1;
        else {
            if (!s->credit) pthread_cond_signal(&s->writable);
            s->credit += m->stream_value;
        }
        break;
    case XBUS_STREAM_DATA: {
        uint32_t n = m->chunk_len;
        if (s->remote_end || m->stream_value != s->rx_seq || n > WINDOW - s->used) {
            bad = 1;
            break;
        }
        ++s->rx_seq;
        uint32_t tail = (s->head + s->used) % WINDOW;
        uint32_t first = n < WINDOW - tail ? n : WINDOW - tail;
        memcpy(s->ring + tail, chunk, first);
        if (first < n) memcpy(s->ring, chunk + first, n - first);
        if (!s->used) pthread_cond_signal(&s->readable);
        s->used += n;
        break;
    }
    case XBUS_STREAM_END:
        if (s->remote_end || m->stream_value != s->rx_seq) bad = 1;
        else {
            s->remote_end = 1;
            pthread_cond_signal(&s->readable);
        }
        break;
    case XBUS_STREAM_ERROR:
    case XBUS_STREAM_CANCEL:
        s->error = m->error_code ? m->error_code : XBUS_ERR_CLOSED;
        break;
    default:
        bad = 1;
    }
    if (bad) s->error = XBUS_ERR_PROTOCOL;
    if (s->error) wake_both(s);
done:
    pthread_mutex_unlock(&s->lock);
    if (bad) xb_stream_reject(s->ch, s->id, XBUS_ERR_PROTOCOL);
}

static xbus_code stream_wait(xbus_stream *s, pthread_cond_t *cv, long long deadline) {
    if (!deadline) return pthread_cond_wait(cv, &s->lock) ? XBUS_ERR_INTERNAL : XBUS_OK;
    long long left = deadline - xb_now_ms();
    if (left <= 0) return XBUS_ERR_TIMEOUT;
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    ts.tv_nsec += (long)(left % 1000) * 1000000;
    ts.tv_sec += left / 1000 + ts.tv_nsec / 1000000000;
    ts.tv_nsec %= 1000000000;
    int rc = pthread_cond_timedwait(cv, &s->lock, &ts);
    return !rc ? XBUS_OK : rc == ETIMEDOUT ? XBUS_ERR_TIMEOUT : XBUS_ERR_INTERNAL;
}

static xbus_code read_stream(xbus_stream *s, void *buf, size_t capacity,
                             size_t *received, int timeout_ms, int grant_ms, int *ready) {
    if (!s || !buf || !capacity || !received) return XBUS_ERR_INVALID_ARG;
    *received = 0;
    long long deadline = timeout_ms < 0 ? 0 : xb_now_ms() + timeout_ms;
    xbus_code rc = XBUS_OK;
    pthread_mutex_lock(&s->lock);
    if (ready) {
        *ready = s->used || s->remote_end || s->error;
        if (!*ready) {
            pthread_mutex_unlock(&s->lock);
            return XBUS_OK;
        }
    }
    while (!s->used && !s->remote_end && !s->error && rc == XBUS_OK)
        rc = stream_wait(s, &s->readable, deadline);
    if (s->error) rc = (xbus_code)s->error;
    if (rc != XBUS_OK || !s->used) {
        pthread_mutex_unlock(&s->lock);
        return rc;
    }
    uint32_t n = capacity < s->used ? (uint32_t)capacity : s->used;
    uint32_t first = n < WINDOW - s->head ? n : WINDOW - s->head;
    memcpy(buf, s->ring + s->head, first);
    memcpy((unsigned char *)buf + first, s->ring, n - first);
    s->head = (s->head + n) % WINDOW;
    s->used -= n;
    s->consumed += n;
    *received = n;
    uint32_t update = !s->remote_end && s->consumed >= XBUS_STREAM_CHUNK ? s->consumed : 0;
    long long due = 0;
    if (update) {
        due = xb_now_ms() + grant_ms;
        if (s->grant_due && s->grant_due < due) due = s->grant_due;
        /* try_read 的调用方有独立的转发预算，保留同步投递语义。 */
        if (s->sending_data && !ready && s->consumed < WINDOW) {
            s->grant_due = due;
            update = 0;
        } else {
            s->consumed = 0;
            s->grant_due = 0;
        }
    }
    pthread_mutex_unlock(&s->lock);
    /* 本次已经交给调用方的数据有效，窗口故障在下次读写返回。 */
    if (update && (rc = grant(s->ch, s->id, update, due)) != XBUS_OK &&
        stream_fail(s, rc))
        xb_stream_reject(s->ch, s->id, rc);
    return XBUS_OK;
}

xbus_code xb_stream_error(xbus_stream *s) {
    if (!s) return XBUS_ERR_CLOSED;
    pthread_mutex_lock(&s->lock);
    xbus_code rc = (xbus_code)s->error;
    pthread_mutex_unlock(&s->lock);
    return rc;
}

void xbus_stream_cancel(xbus_stream *s) {
    if (s && stream_fail(s, XBUS_ERR_CLOSED))
        (void)part(s->ch, s->id, XBUS_STREAM_CANCEL, 0, NULL, 0, 0, xb_now_ms() + 10);
}

xbus_code xbus_stream_write(xbus_stream *s, const void *data, size_t size, int timeout_ms) {
    if (!s || (!data && size)) return XBUS_ERR_INVALID_ARG;
    long long deadline = timeout_ms < 0 ? 0 : xb_now_ms() + timeout_ms;
    xbus_code rc = XBUS_OK;
    const unsigned char *p = data;
    while (size) {
        pthread_mutex_lock(&s->lock);
        while (!s->credit && !s->error && !s->local_end && rc == XBUS_OK) {
#ifdef XB_STREAM_BENCH
            uint64_t begin = xb_probe_start();
#endif
            rc = stream_wait(s, &s->writable, deadline);
#ifdef XB_STREAM_BENCH
            xb_probe_elapsed(XB_WAIT_CREDIT, begin);
#endif
        }
        if (s->error || s->local_end) {
            rc = s->error ? (xbus_code)s->error : XBUS_ERR_CLOSED;
            pthread_mutex_unlock(&s->lock);
            return rc;
        }
        if (rc != XBUS_OK) {
            /* 超时即终止。读者不能在解锁和记录错误之间继续返还额度。 */
            s->error = rc;
            wake_both(s);
            pthread_mutex_unlock(&s->lock);
            xb_stream_reject(s->ch, s->id, rc);
            return rc;
        }
        uint32_t n = size < XBUS_STREAM_CHUNK ? (uint32_t)size : XBUS_STREAM_CHUNK;
        if (n > s->credit) n = s->credit;
        s->credit -= n;
        uint32_t seq = s->tx_seq++;
        s->sending_data = 1;
        pthread_mutex_unlock(&s->lock);
        rc = part(s->ch, s->id, XBUS_STREAM_DATA, seq, p, n, 0, deadline);

        /* 查待发额度与交还发送权在同一临界区。必须先发 WINDOW，
         * 再等下一帧的 credit，即使本次 DATA 是最后一帧。 */
        pthread_mutex_lock(&s->lock);
        s->sending_data = 0;
        long long due = s->grant_due;
        s->grant_due = 0;
        uint32_t update = 0;
        if (rc == XBUS_OK && s->error) rc = (xbus_code)s->error;
        if (rc == XBUS_OK && due && !s->remote_end) {
            update = s->consumed;
            s->consumed = 0;
        }
        pthread_mutex_unlock(&s->lock);
        if (update) {
            if (deadline && deadline < due) due = deadline;
            rc = xb_now_ms() >= due ? XBUS_ERR_TIMEOUT : grant(s->ch, s->id, update, due);
        }
        if (rc != XBUS_OK) {
            if (stream_fail(s, rc)) xb_stream_reject(s->ch, s->id, rc);
            return rc;
        }
        size -= n;
        p += n;
    }
    return XBUS_OK;
}

xbus_code xbus_stream_read(xbus_stream *s, void *buf, size_t capacity,
                           size_t *received, int timeout_ms) {
    return read_stream(s, buf, capacity, received, timeout_ms, 1000, NULL);
}

xbus_code xb_stream_try_read(xbus_stream *s, void *buf, size_t capacity, size_t *n,
                             int timeout_ms, int *ready) {
    return read_stream(s, buf, capacity, n, 0, timeout_ms, ready);
}

xbus_code xb_stream_try_write(xbus_stream *s, const void *bytes, size_t len, int timeout_ms, int *ready) {
    if (!s || !bytes || !len || len > XBUS_STREAM_CHUNK) return XBUS_ERR_INVALID_ARG;
    /* 独占写者，检查后只有接收线程能修改窗口，且只会增加额度。 */
    pthread_mutex_lock(&s->lock);
    *ready = s->error || s->local_end || s->credit >= len;
    pthread_mutex_unlock(&s->lock);
    return *ready ? xbus_stream_write(s, bytes, len, timeout_ms) : XBUS_OK;
}

xbus_code xbus_stream_finish(xbus_stream *s) {
    return xb_stream_finish_timed(s, -1);
}

xbus_code xb_stream_finish_timed(xbus_stream *s, int timeout_ms) {
    if (!s) return XBUS_ERR_INVALID_ARG;
    pthread_mutex_lock(&s->lock);
    if (s->error || s->local_end) {
        xbus_code rc = (xbus_code)s->error;
        pthread_mutex_unlock(&s->lock);
        return rc;
    }
    uint32_t seq = s->tx_seq;
    pthread_mutex_unlock(&s->lock);
    long long deadline = timeout_ms < 0 ? 0 : xb_now_ms() + timeout_ms;
    xbus_code rc = part(s->ch, s->id, XBUS_STREAM_END, seq, NULL, 0, 0, deadline);
    pthread_mutex_lock(&s->lock);
    if (rc == XBUS_OK) s->local_end = 1;
    else if (!s->error) {
        s->error = rc;
        wake_both(s);
    }
    pthread_mutex_unlock(&s->lock);
    return rc;
}

static void *client_pump(void *arg) {
    xbus_stream *s = arg;
    for (;;) {
        xbus_message m = {0};
        const uint8_t *chunk;
        xbus_code rc = receive(s->ch, s->id, &m, 0, &chunk);
        if (rc == XBUS_OK) feed(s, &m, chunk);
        xbus_message_free(&m);
        if (rc != XBUS_OK) {
            stream_fail(s, rc);
            return NULL;
        }
    }
}

xbus_code xbus_stream_open(const char *path, const char *name, const char *dst,
                           const char *op, const char *params, int timeout_ms,
                           xbus_stream **out) {
    if (!out) return XBUS_ERR_INVALID_ARG;
    *out = NULL;
    if (!timeout_ms) return XBUS_ERR_INVALID_ARG;
    long long deadline = timeout_ms < 0 ? 0 : xb_now_ms() + timeout_ms;
    xbus_message m = {0}, ack = {0};
    xbus_channel *ch = NULL;
    xbus_stream *s = NULL;
    xbus_code rc = xbus_message_request(&m, dst, op, params);
    if (rc != XBUS_OK) goto done;
    rc = xb_client_open_until(path, name, deadline ? deadline : xb_now_ms() + XB_OPEN_TIMEOUT_MS, &ch);
    if (rc != XBUS_OK) goto done;
    m.kind = XBUS_STREAM_OPEN;
    m.timeout_ms = timeout_ms < 0 ? XB_TIMEOUT_INFINITE : (uint32_t)timeout_ms;
    rc = xb_channel_send(ch, &m, deadline);
    if (rc != XBUS_OK) goto done;
    s = stream_new(ch, m.req_id);
    if (!s) { rc = XBUS_ERR_UNAVAILABLE; goto done; }
    s->client = 1;
    rc = grant(ch, s->id, WINDOW, deadline);
    if (rc == XBUS_OK) rc = receive(ch, s->id, &ack, deadline, NULL);
    if (rc != XBUS_OK) goto done;
    if (ack.kind != XBUS_STREAM_WINDOW) { rc = XBUS_ERR_PROTOCOL; goto done; }
    s->credit = ack.stream_value;
    if (pthread_create(&s->pump, NULL, client_pump, s)) { rc = XBUS_ERR_INTERNAL; goto done; }
    *out = s;
done:
    xbus_message_free(&m);
    xbus_message_free(&ack);
    if (rc != XBUS_OK) {
        if (s) stream_free(s);
        xbus_channel_close(ch);
    }
    return rc;
}

void xbus_stream_close(xbus_stream *s) {
    if (!s || !s->client) return;
    xbus_stream_cancel(s);
    shutdown(s->ch->fd, SHUT_RDWR);
    pthread_join(s->pump, NULL);
    xbus_channel_close(s->ch);
    stream_free(s);
}

static _Thread_local xbus_channel *serving;
int xb_stream_is_worker(xbus_channel *ch) { return serving == ch; }

/* 模块 worker 始终负责收帧，业务线程可阻塞等待对端窗口。模块关闭时先唤醒再等退出。 */
static void *serve_stream(void *arg) {
    xbus_stream *s = arg;
    xbus_channel *ch = s->ch;
    xbus_message *m = &s->open;
    serving = ch;
    xbus_request r = {.kind = XBUS_STREAM_OPEN, .req_id = s->id, .channel = ch, .user = ch->user,
                      .src = m->src ? m->src : "", .dst = m->dst ? m->dst : "",
                      .op = m->op ? m->op : "", .body = m->body, .timeout_ms = m->timeout_ms};
    int rc = grant(ch, s->id, WINDOW, 0);
    if (rc == XBUS_OK) rc = ch->stream_handler(&r, s);
    if (r.error_code) rc = r.error_code;
    free(r.reply_body);
    if (rc == XBUS_OK) (void)xbus_stream_finish(s);
    else if (stream_fail(s, rc)) xb_stream_reject(ch, s->id, rc);
    pthread_mutex_lock(&ch->stream_lock);
    xbus_stream **p = &ch->streams;
    while (*p != s) p = &(*p)->next;
    *p = s->next;
    --ch->stream_count;
    pthread_cond_broadcast(&ch->stream_done);
    pthread_mutex_unlock(&ch->stream_lock);
    stream_free(s);
    serving = NULL;
    return NULL;
}

static xbus_code serve_open(xbus_channel *ch, xbus_message *m) {
    if (!ch->stream_handler) return XBUS_ERR_NOT_SUPPORTED;
    xbus_stream *s = stream_new(ch, m->req_id);
    if (!s) return XBUS_ERR_UNAVAILABLE;
    s->open = *m;
    *m = (xbus_message){0};
    pthread_mutex_lock(&ch->stream_lock);
    if (ch->stream_count < XB_MODULE_MAX_STREAMS) {
        pthread_attr_t attr;
        pthread_attr_init(&attr);
        pthread_attr_setdetachstate(&attr, PTHREAD_CREATE_DETACHED);
        pthread_attr_setstacksize(&attr, 1024u * 1024u);
        pthread_t thread;
        int rc = pthread_create(&thread, &attr, serve_stream, s);
        pthread_attr_destroy(&attr);
        if (!rc) {
            s->next = ch->streams;
            ch->streams = s;
            ++ch->stream_count;
            pthread_mutex_unlock(&ch->stream_lock);
            return XBUS_OK;
        }
    }
    pthread_mutex_unlock(&ch->stream_lock);
    stream_free(s);
    return XBUS_ERR_UNAVAILABLE;
}

int xb_stream_dispatch(xbus_channel *ch, xbus_message *m, long long *deadline, const uint8_t *chunk) {
    uint64_t id = m->req_id;
    if (m->kind == XBUS_STREAM_OPEN) {
        xbus_code rc;
        if (!(ch->peer_feat & XBUS_FEAT_STREAM)) rc = XBUS_ERR_NOT_SUPPORTED;
        else if (!xb_refresh_budget(m, *deadline)) rc = XBUS_ERR_TIMEOUT;
        else if (m->stream_value) rc = bulk_start(ch, m, *deadline, 0);
        else rc = serve_open(ch, m);
        if (rc != XBUS_OK) xb_stream_reject(ch, id, rc);
        return 1;
    }
    pthread_mutex_lock(&ch->stream_lock);
    for (xbus_stream *s = ch->streams; s; s = s->next) {
        if (s->id != id) continue;
        feed(s, m, chunk);
        pthread_mutex_unlock(&ch->stream_lock);
        return 1;
    }
    xb_bulk *b = *bulk_find(ch, id);
    pthread_mutex_unlock(&ch->stream_lock);
    /* 只有 worker 能删除节点。发送一批数据期间允许其他线程登记回复。 */
    if (!b) {
        if (m->kind == XBUS_STREAM_DATA) xb_stream_reject(ch, id, XBUS_ERR_CLOSED);
        return 1;
    }
    int aborted = m->kind == XBUS_STREAM_ERROR || m->kind == XBUS_STREAM_CANCEL;
    xbus_code rc = aborted ? XBUS_ERR_CLOSED : bulk_pump(ch, b, m, chunk);
    if (rc == XBUS_OK && !b->done) return 1;
    pthread_mutex_lock(&ch->stream_lock);
    *bulk_find(ch, id) = b->next;
    --ch->stream_count;
    pthread_mutex_unlock(&ch->stream_lock);
    int deliver = rc == XBUS_OK && !b->sending;
    if (deliver) {
        xbus_message_free(m);
        *m = b->meta;
        b->meta = (xbus_message){0};
        m->kind = XBUS_REQUEST;
        m->stream_value = 0;
        m->body = b->data;
        b->data = NULL;
        *deadline = b->deadline;
    } else if (rc != XBUS_OK && !aborted) {
        /* Broker 在上传 END 后已转入普通等待回复状态，JSON 校验失败也必须结算。 */
        if (!b->sending && m->kind == XBUS_STREAM_END)
            (void)part(ch, id, XBUS_REPLY, 0, NULL, 0, rc, 0);
        else xb_stream_reject(ch, id, rc);
    }
    xb_bulk_release(b);
    return !deliver;
}

void xb_stream_shutdown(xbus_channel *ch) {
    pthread_mutex_lock(&ch->stream_lock);
    for (xbus_stream *s = ch->streams; s; s = s->next)
        stream_fail(s, XBUS_ERR_UNAVAILABLE);
    while (ch->streams) pthread_cond_wait(&ch->stream_done, &ch->stream_lock);
    while (ch->bulk) {
        xb_bulk *b = ch->bulk;
        ch->bulk = b->next;
        --ch->stream_count;
        xb_bulk_release(b);
    }
    pthread_mutex_unlock(&ch->stream_lock);
}
