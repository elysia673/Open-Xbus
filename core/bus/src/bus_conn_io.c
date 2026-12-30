#include "bus_internal.h"
#include "bus_trace_internal.h"

#include <unistd.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/uio.h>

static int uses_data_budget(xb_out_kind kind) {
    return kind == XB_OUT_DATA || kind == XB_OUT_STREAM;
}

static void out_release(xb_conn *c, const xb_out_item *it) {
    if (uses_data_budget(it->kind) && c->broker != NULL)
        xb_out_release(c->broker, xb_executor_index(c->broker), it->len);
}

/* 入队的内层实现: 调用方必须已持有 c->qlock。
 * Broker 只把消息放进目标连接的出站队列; 真正的 send 由事件循环做,
 * 目标模块不读也不会阻塞路由/其它连接。数据帧受每连接与全局预算约束; 控制帧
 * (错误/握手/REGISTER_ACK) 独立于全局数据预算, 但仍受每连接队列上限约束。 */
static xbus_code reserve_locked(xb_conn *c, size_t len, xb_out_kind kind, xb_out_item **out) {
    xb_out_item *it;
    if (c->closing) return XBUS_ERR_UNAVAILABLE;
    /* 共用 FIFO 保持 DATA/END 顺序。流积压不能吃掉 RPC 和控制帧的槽位。 */
    size_t limit = c->policy.max_queue_bytes;
    if (limit && uses_data_budget(kind) &&
        (c->data_qbytes >= limit || len > limit - c->data_qbytes)) return XBUS_ERR_UNAVAILABLE;
    if (kind == XB_OUT_STREAM) {
        if (c->stream_qcount >= XB_STREAM_OUT_MAX_MSGS ||
            len > XB_STREAM_OUT_MAX_BYTES - c->stream_qbytes)
            return XBUS_ERR_UNAVAILABLE;
    } else if (kind == XB_OUT_WINDOW) {
        if (c->window_qcount >= XB_OUT_MAX_WINDOWS) return XBUS_ERR_UNAVAILABLE;
    } else {
        size_t ordinary = c->qbytes - c->stream_qbytes - c->window_qcount * XBUS_FRAME_HEADER_SIZE;
        if (c->qcount - c->stream_qcount - c->window_qcount >= XB_OUT_MAX_MSGS ||
            len > XB_OUT_MAX_BYTES - ordinary) return XBUS_ERR_UNAVAILABLE;
    }
    if (uses_data_budget(kind) && c->broker != NULL &&
        !xb_out_reserve(c->broker, xb_executor_index(c->broker), len))
        return XBUS_ERR_UNAVAILABLE;
    it = xb_out_pool_take_locked(c, len);
    if (!it) {
        if (uses_data_budget(kind) && c->broker != NULL)
            xb_out_release(c->broker, xb_executor_index(c->broker), len);
        return XBUS_ERR_INTERNAL;
    }
    it->next = NULL;
    it->len = len;
    it->kind = kind;
    it->source = it->ticket = 0;
    it->deadline = 0;
    it->credit = 0;
    *out = it;
    return XBUS_OK;
}

static void push_locked(xb_conn *c, xb_out_item *it) {
    if (c->qtail) {
        c->qtail->next = it;
    } else {
        c->qhead = it;
    }
    c->qtail = it;
    c->qcount++;
    c->qbytes += it->len;
    if (uses_data_budget(it->kind)) {
        c->data_qbytes += it->len;
        if (c->policy.queue_high_bytes && !c->backpressured && c->data_qbytes >= c->policy.queue_high_bytes) {
            c->backpressured = 1;
            if (c->broker) atomic_fetch_add(&c->broker->pressure_on, 1);
        }
    }
    if (it->kind == XB_OUT_STREAM) {
        c->stream_qcount++;
        c->stream_qbytes += it->len;
    } else if (it->kind == XB_OUT_WINDOW) {
        c->window_qcount++;
    }
    if (c->qcount == 1 && c->reader) xb_reactor_schedule(c, XB_IO_WRITE);
}

static xbus_code enqueue_locked(xb_conn *c, const void *data, size_t len, xb_out_kind kind) {
    xb_out_item *it;
    xbus_code rc = reserve_locked(c, len, kind, &it);
    if (rc != XBUS_OK) return rc;
    if (len) memcpy(it->data, data, len);
    push_locked(c, it);
    return XBUS_OK;
}

xbus_code xb_conn_enqueue_locked(xb_conn *c, const void *data, size_t len) {
    return enqueue_locked(c, data, len, XB_OUT_DATA);
}

xbus_code xb_conn_enqueue_control_locked(xb_conn *c, const void *data, size_t len) {
    return enqueue_locked(c, data, len, XB_OUT_CONTROL);
}

xbus_code xb_conn_send_bytes(xb_conn *c, const void *data, size_t len) {
    xbus_code rc;
    if (!c || (data == NULL && len != 0)) return XBUS_ERR_INVALID_ARG;
    if (len > XBUS_MAX_MESSAGE) return XBUS_ERR_TOO_LARGE;
    pthread_mutex_lock(&c->qlock);
    rc = xb_conn_enqueue_locked(c, data, len);
    pthread_mutex_unlock(&c->qlock);
    return rc;
}

/* 只用于握手阶段: 一行文本 + '\n' */
static xbus_code send_line_internal(xb_conn *c, const char *line, xb_out_kind kind) {
    if (!c || !line) return XBUS_ERR_INVALID_ARG;
    size_t len = strlen(line);
    if (len >= XBUS_MAX_MESSAGE) return XBUS_ERR_TOO_LARGE;
    xb_out_item *it;
    pthread_mutex_lock(&c->qlock);
    xbus_code rc = reserve_locked(c, len + 1, kind, &it);
    if (rc == XBUS_OK) {
        memcpy(it->data, line, len);
        it->data[len] = '\n';
        push_locked(c, it);
    }
    pthread_mutex_unlock(&c->qlock);
    return rc;
}

xbus_code xb_conn_send_line(xb_conn *c, const char *line) {
    return send_line_internal(c, line, XB_OUT_DATA);
}

xbus_code xb_conn_send_control_line(xb_conn *c, const char *line) {
    return send_line_internal(c, line, XB_OUT_CONTROL);
}

static xbus_code send_message_internal(xb_conn *c, xbus_message *m, xb_out_kind kind, long long deadline,
                                       const xb_field_view *validated_body, unsigned slot, uint64_t source) {
    xb_frame_plan plan;
    xb_out_item *it;
    if (!c || !m) return XBUS_ERR_INVALID_ARG;
    /* 序号分配 + 编码 + 入队必须在同一个 qlock 临界区里。此前只有 ++seq_out 在锁内,
     * 编码与入队在锁外 —— 两个并发路由到同一连接的发送者会各自拿到递增序号却被穿插入队,
     * 线上帧序与 sequence 不一致 (接收侧 seq_in_last 这个诊断字段因此可能非单调, 将来若要
     * 用 sequence 做乱序检测/重传就是地雷)。原样转发时可复用入站正文的校验结果。 */
    pthread_mutex_lock(&c->qlock);
    /* 已开始的流、回复、协议控制帧不受软水位阻断。生命周期控制请求
     * 可用剩余的硬额度，但仍受调用方、模块、全局预算约束。 */
    unsigned weight = 1;
    if (m->kind == XBUS_REQUEST && c->policy.control_weight > 1 &&
        (xb_verb_bit(m->op) & (XBUS_VERB_OPEN | XBUS_VERB_CLOSE | XBUS_VERB_START | XBUS_VERB_STOP)))
        weight = c->policy.control_weight;
    if (c->backpressured && weight == 1 &&
        (m->kind == XBUS_REQUEST || m->kind == XBUS_NOTIFY || m->kind == XBUS_STREAM_OPEN)) {
        if (c->broker) atomic_fetch_add(&c->broker->pressure_rejected, 1);
        pthread_mutex_unlock(&c->qlock);
        return XBUS_ERR_UNAVAILABLE;
    }
    m->sequence = ++c->seq_out;
    xbus_code rc = xb_refresh_budget(m, deadline)
        ? xb_frame_prepare(m, deadline, validated_body, &plan) : XBUS_ERR_TIMEOUT;
    if (rc == XBUS_OK) {
        if (slot) plan.header.interface_id = slot;
        if (m->kind == XBUS_STREAM_DATA) kind = XB_OUT_STREAM;
        else if (m->kind == XBUS_STREAM_WINDOW && plan.len == XBUS_FRAME_HEADER_SIZE)
            kind = XB_OUT_WINDOW;
        rc = reserve_locked(c, plan.len, kind, &it);
    }
    if (rc == XBUS_OK) {
        rc = xb_frame_write(&plan, (uint16_t)c->proto_ver, (uint8_t *)it->data, it->len);
        if (rc == XBUS_OK) {
            if (source && m->kind == XBUS_REQUEST) {
                it->deadline = deadline;
                it->ticket = m->req_id;
                if (c->policy.fair_quantum_bytes) {
                    it->source = source;
                    it->sequence = m->sequence;
                    it->weight = weight;
                }
            }
            push_locked(c, it);
        } else {
            out_release(c, it);
            xb_out_pool_recycle_locked(c, it);
        }
    }
    pthread_mutex_unlock(&c->qlock);
    return rc;
}

/* 数据报与帧写队列相互独立，单个通知发布一批连续记录。 */
xbus_code xb_conn_ring_wake(xb_conn *c, uint64_t first, unsigned count) {
    xb_ring_event ev = {first, count, 0};
    if (xb_ring_send(c->ring_plus_one - 1, &ev)) return XBUS_OK;
    // 数据报发送失败时对端没有收到任何字节。只转发通知，保留原批次和票号。
    xbus_message wake = {.kind = XBUS_PONG, .req_id = first, .method_id = count};
    return send_message_internal(c, &wake, XB_OUT_DATA, 0, NULL, XB_RING_WAKE, 0);
}

xbus_code xb_conn_send_message(xb_conn *c, xbus_message *m) {
    return send_message_internal(c, m, XB_OUT_DATA, 0, NULL, 0, 0);
}

xbus_code xb_conn_forward(xb_conn *c, uint64_t source, xbus_message *m, long long deadline,
                          const xb_field_view *validated_body) {
    return send_message_internal(c, m, XB_OUT_DATA, deadline, validated_body, 0, source);
}

xbus_code xb_conn_send_slot(xb_conn *c, xbus_message *m, long long deadline, unsigned slot) {
    xbus_message notice = *m;
    notice.body = NULL;
    return send_message_internal(c, &notice, XB_OUT_DATA, deadline, NULL, slot, 0);
}

xbus_code xb_conn_send_control_message(xb_conn *c, xbus_message *m) {
    return send_message_internal(c, m, XB_OUT_CONTROL, 0, NULL, 0, 0);
}

static void pop_locked(xb_conn *c) {
    xb_out_item *it = c->qhead;
    c->qhead = it->next;
    if (!c->qhead) c->qtail = NULL;
    c->qcount--;
    c->qbytes -= it->len;
    if (uses_data_budget(it->kind)) {
        assert(c->data_qbytes >= it->len);
        c->data_qbytes -= it->len;
        if (c->backpressured && c->data_qbytes <= c->policy.queue_low_bytes) {
            c->backpressured = 0;
            if (c->broker) atomic_fetch_add(&c->broker->pressure_off, 1);
        }
    }
    if (it->kind == XB_OUT_STREAM) {
        c->stream_qcount--;
        c->stream_qbytes -= it->len;
    } else if (it->kind == XB_OUT_WINDOW) {
        c->window_qcount--;
    }
    c->write_off = 0;
    c->write_until = 0;
    out_release(c, it);
    xb_out_pool_recycle_locked(c, it);
}

void xb_conn_discard(xb_conn *c) {
    pthread_mutex_lock(&c->qlock);
    c->closing = 1;
    while (c->qhead) pop_locked(c);
    pthread_mutex_unlock(&c->qlock);
}

/* 必须先释放 qlock 才能进入事务分片。取消、断连和票号复用时不重复结算。 */
static void expire_queued(xb_conn *c, uint64_t ticket) {
    xb_reactor *r = &c->broker->reactors[xb_ticket_owner(ticket)];
    xb_route_enter(r);
    xb_pending *p = xb_pending_get(r, ticket);
    if (p && p->target == c && !p->stream) {
        XB_TRACE_END(r, p, XBUS_ERR_TIMEOUT);
        ++r->stats.expired;
        ++r->stats.queue_expired;
        xb_send_error(p->caller, p->caller_id, 1, XBUS_ERR_TIMEOUT);
        xb_pending_del(r, ticket);
    }
    xb_route_leave(r);
}

xb_flush_result xb_conn_flush(xb_conn *c) {
    xb_flush_result rc = XB_FLUSH_EMPTY;
    pthread_mutex_lock(&c->qlock);
    /* 最多推进 32 帧。单帧直接 send，积压时合并相邻帧，短写仅保留队首偏移。 */
    int remaining = 32;
    while (c->qhead) {
        xb_out_item *it = c->qhead;
        if (!remaining) { rc = XB_FLUSH_YIELD; break; }
        if (it->source) {
            xb_fair_schedule(c);
            it = c->qhead;
        }
        long long now = xb_now_ms();
        if (!c->write_off && it->deadline && now >= it->deadline) {
            uint64_t ticket = it->ticket;
            pop_locked(c);
            --remaining;
            pthread_mutex_unlock(&c->qlock);
            expire_queued(c, ticket);
            pthread_mutex_lock(&c->qlock);
            continue;
        }
        if (!c->write_until) c->write_until = now + XB_WRITE_DEADLINE_MS;
        if (now >= c->write_until) { rc = XB_FLUSH_ERROR; break; }
        if (!it->len) {
            pop_locked(c);
            --remaining;
            continue;
        }
        struct iovec vec[16];
        int count = 0;
        size_t off = c->write_off, bytes = 0;
        for (; it && count < 16 && count < remaining && bytes < XBUS_MAX_MESSAGE; it = it->next) {
            if (it->source || (!off && it->deadline && now >= it->deadline)) break;
            vec[count++] = (struct iovec){it->data + off, it->len - off};
            bytes += it->len - off;
            off = 0;
        }
        /* 只有 owner 能摘除队首，生产者只向队尾追加。向量快照在系统调用期间有效，
         * 多 Reactor 下避免让其他路由线程持全局锁等待 send。 */
        int shared = c->broker && c->broker->reactor_count > 1;
        if (shared) pthread_mutex_unlock(&c->qlock);
        xb_write_result result = xb_transport_writev(c->fd, vec, count,
                                                      c->shared ? &c->shared_fd : NULL,
                                                      &c->pass_plus_one);
        if (shared) pthread_mutex_lock(&c->qlock);
        if (result.status == XB_WRITE_INTERRUPTED) continue;
        if (result.status == XB_WRITE_BLOCKED) { rc = XB_FLUSH_BLOCKED; break; }
        if (result.status == XB_WRITE_ERROR) { rc = XB_FLUSH_ERROR; break; }
        size_t n = result.bytes;
        while (n > 0) {
            size_t left = c->qhead->len - c->write_off;
            if (n < left) {
                c->write_off += n;
                if (!c->write_until) c->write_until = now + XB_WRITE_DEADLINE_MS;
                break;
            }
            n -= left;
            pop_locked(c);
            --remaining;
        }
    }
    pthread_mutex_unlock(&c->qlock);
    return rc;
}

void xb_conn_abort(xb_conn *c) {
    if (!c) return;
    pthread_mutex_lock(&c->qlock);
    c->closing = 1;
    pthread_mutex_unlock(&c->qlock);
    xb_reactor_schedule(c, XB_IO_ABORT);
}

void xb_send_error(xb_conn *c, uint64_t id, int has_id, int code) {
    xbus_code rc = XBUS_ERR_INTERNAL;
    if (c != NULL && c->broker != NULL) {
        atomic_fetch_add_explicit(&xb_local_stats(c->broker)->errors, 1, memory_order_relaxed);
    }
    if (c == NULL) return;
    if (!c->framed) {
        char *line = xb_rpc_error_line(id, has_id, code);
        if (line != NULL) {
            rc = xb_conn_send_control_line(c, line);
            free(line);
        }
    } else {
        xbus_message m;
        xbus_message_init(&m);
        m.kind = XBUS_REPLY;
        m.req_id = has_id ? id : 0;
        m.error_code = code;
        rc = xb_conn_send_control_message(c, &m);
        xbus_message_free(&m);
    }
    if (rc != XBUS_OK) {
        /* 控制帧也受每连接队列上限约束。队列满/连接正关时不能静默吞掉错误让调用方
         * 误等到超时: 关连接, xb_conn_cleanup 会精确摘掉并完成相关 pending。 */
        if (c->broker != NULL) atomic_fetch_add_explicit(&xb_local_stats(c->broker)->drops, 1, memory_order_relaxed);
        xb_conn_abort(c);
    }
}
