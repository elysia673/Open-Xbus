/* Broker 只协调入站协议、连接摘除、周期维护与主循环。 */
#include "bus_internal.h"

/* 返回 0 = 连接可继续; 非 0 = 帧已不可信, 事件循环应断开该连接。
 *
 * 为什么分两级: send_error(c, 0, 0, code) 发出的 REPLY 带 req_id=0, 而客户端
 * channel_call_impl 只接受 req_id 与自己请求相等的 REPLY, 其余一律当"非本次请求的回复"
 * 静默丢弃并继续循环到 deadline —— 于是帧级 PROTOCOL 错误在客户端表现成 TIMEOUT,
 * 既拿不到真因又白等满整个超时, 是最坏组合。所以按能不能取到 req_id 分两条路:
 *   (a) 帧头都解不出来 (magic/长度/TLV/reserved 坏) -> 流已不可信, 尽力发一个不带 id 的
 *       错误供裸客户端诊断, 然后断开; 客户端的 read 会立刻拿到 CLOSED, 快速失败且真因准确。
 *   (b) 帧头完好、只是 payload/类型/版本不对 -> 用头里的 request_id 精确回错, 连接保留。
 * 结构校验时收集单值字段，消息解码复用同一份帧头和字段索引。 */
static int dispatch_frame(xbus_broker *b, xb_conn *c, const uint8_t *data, size_t len) {
    xb_indexed_frame frame;
    xbus_message msg;
    xbus_code rc;

    if (xb_frame_index(data, len, &frame) != XBUS_FRAME_OK) {
        xb_send_error(c, 0, 0, XBUS_ERR_PROTOCOL); /* (a) 取不到 req_id, 断开 */
        return -1;
    }
    if (frame.view.header.message_type == XBUS_FRAME_READY) {
        xb_registry_ready(b, c);
        return 0;
    }
    long long deadline = 0;
    rc = xb_frame_unpack_borrowed(&frame, &msg, &deadline, c->owner);
    if (rc != XBUS_OK) {
        xb_send_error(c, frame.view.header.request_id, 1, rc); /* (b) */
        return 0;
    }
    c->seq_in_last = msg.sequence; /* 只记录不强制: 可靠流上不做重传/乱序检测 */
    /* 帧版本必须等于本连接协商值: 解码层只卡 [1,当前], 连接级一致性在这里 */
    if (frame.view.header.version != (uint16_t)c->proto_ver) {
        xb_send_error(c, frame.view.header.request_id, 1, XBUS_ERR_PROTOCOL); /* (b) */
        return 0;
    }
    /* 完整且合法的帧才续租。 */
    if (c->heartbeat_interval_ms > 0)
        atomic_store_explicit(&c->last_seen_ms, xb_now_ms(), memory_order_relaxed);
    const uint32_t control = frame.view.header.interface_id;
    switch (msg.kind) {
    case XBUS_PING:
        return xb_session_ping(b, c, &msg, control);
    case XBUS_REGISTER:
        xb_registry_update(b, c, &msg, &frame.view);
        break;
    case XBUS_PONG:
    case XBUS_REGISTER_ACK:
        xb_send_error(c, msg.req_id, 1, XBUS_ERR_PROTOCOL);
        break;
    default:
        xb_route_message(b, c, &msg, deadline, &frame.fields[XB_FIELD_BODY - XB_FIELD_SRC], control);
        break;
    }
    return 0;
}

/* 每轮最多解析 32 条。即使内核已无可读字节，也要续处理 reader 中的粘包。 */
int xb_conn_read_ready(xb_conn *c) {
    xbus_broker *b = c->broker;
    for (int i = 0; i < 32 && atomic_load(&b->running); ++i) {
        xbus_code rc;
        if (!c->opened && xb_now_ms() >= c->open_until) {
            xb_send_error(c, 0, 0, XBUS_ERR_TIMEOUT);
            return -1;
        }
        if (!c->framed) {
            char *line = NULL;
            rc = xb_reader_read(c->reader, &line, 0);
            if (rc == XBUS_ERR_INVALID_ARG) continue;
            if (rc == XBUS_OK) xb_session_open(b, c, line);
        } else {
            const uint8_t *frame = NULL;
            size_t len = 0;
            rc = xb_reader_read_frame(c->reader, &frame, &len, 0);
            if (rc == XBUS_OK && dispatch_frame(b, c, frame, len) != 0) return -1;
        }
        if (rc == XBUS_ERR_TIMEOUT) return 0;
        if (rc != XBUS_OK) {
            if (rc != XBUS_ERR_CLOSED) xb_send_error(c, 0, 0, rc);
            return -1;
        }
        if (c->events & XB_IO_ABORT) return -1;
        /* 水平触发。用户缓冲已空时让内核报告下一批，避免每帧再 recv 一次 EAGAIN。 */
        if (!c->reader->len) return 0;
    }
    return c->reader->used < c->reader->len;
}

void xb_conn_cleanup(xbus_broker *b, xb_conn *c) {
    registry_lock(b);
    /* 已经读完的回复先于同一个 fd 上的 EOF 完成。 */
    for (unsigned i = 0; i < b->reactor_count; ++i) xb_drain_completions(&b->reactors[i]);
    int removed = xb_registry_detach_locked(b, c);
    for (unsigned i = 0; i < b->reactor_count; ++i)
        xb_transactions_disconnect(&b->reactors[i], c);
    if (removed && !c->no_watch) xb_watch_emit_locked(b, "unregister", c);
    registry_unlock(b);
}

/* 维护周期按单调时钟推进，和每秒收到的事件数量无关。 */
void xb_broker_maintain(xbus_broker *b, long long now) {
    xb_hot_maintain(b, now);
    registry_lock(b);
    for (int i = 0; i < b->connections.count; ++i) {
        xb_conn *c = b->connections.entries[i];
        if (c->detached) continue;
        pthread_mutex_lock(&c->qlock);
        xb_out_pool_trim_locked(c, now);
        pthread_mutex_unlock(&c->qlock);
        /* 正在执行请求的模块由调用方预算约束，不用空闲租约回收。 */
        if (xb_session_expired_locked(c, now)) xb_conn_abort(c);
    }
    registry_unlock(b);
}

void xbus_broker_serve(xbus_broker *b) {
    if (!b || atomic_exchange(&b->serve_active, 1)) return;
    if (atomic_load(&b->cleaned)) {
        atomic_store(&b->serve_active, 0);
        return;
    }
    xb_reactor_run(b);
    atomic_store(&b->running, 0);
    xb_lifecycle_cleanup(b);
    atomic_store(&b->serve_active, 0);
}

int xbus_broker_http_port(const xbus_broker *b) { return b ? b->http_port : 0; }

int xbus_broker_udp_port(const xbus_broker *b) { return b ? b->udp_port : 0; }
