#include "channel_internal.h"
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#define CHECK(x) do { if (!(x)) { fprintf(stderr, "%d: %s\n", __LINE__, #x); abort(); } } while (0)

static int fail_alloc, step;
void *fault_alloc(size_t n) {
    return fail_alloc ? NULL : malloc(n);
}

/* 仅测试对象替换 send 和 sendmsg，其他操作仍使用真实 socketpair。 */
ssize_t xb_io_send(int fd, const void *buf, size_t len, int flags) {
    switch (++step) {
        case 1: errno = EINTR; return -1;
        case 2: return send(fd, buf, 2, flags);
        case 3: errno = EAGAIN; return -1;
        case 5: errno = EPIPE; return -1;
        default: return send(fd, buf, len, flags);
    }
}

static int vector_step, vector_count;
ssize_t xb_io_sendmsg(int fd, const struct msghdr *msg, int flags) {
    ++vector_count;
    if (vector_step == 1) {
        ++vector_step;
        errno = EINTR;
        return -1;
    }
    if (vector_step == 2) {
        CHECK(msg->msg_iovlen == 3);
        struct iovec vec[] = {msg->msg_iov[0], msg->msg_iov[1]};
        vec[1].iov_len = 7;
        struct msghdr part = {.msg_iov = vec, .msg_iovlen = 2};
        ++vector_step;
        return sendmsg(fd, &part, flags);
    }
    if (vector_step == 3) {
        ++vector_step;
        errno = EAGAIN;
        return -1;
    }
    return sendmsg(fd, msg, flags);
}

static uint64_t read_id(xb_reader *r, unsigned sequence, int error) {
    const uint8_t *frame;
    size_t len;
    xbus_message m = {0};
    CHECK(!xb_reader_read_frame(r, &frame, &len, 500));
    CHECK(!xb_frame_decode_message(frame, len, &m, NULL));
    CHECK(m.sequence == sequence && m.error_code == error);
    uint64_t id = m.req_id;
    xbus_message_free(&m);
    return id;
}

static void client_batch(void) {
    int pair[2];
    CHECK(!socketpair(AF_UNIX, SOCK_STREAM, 0, pair));
    xbus_channel ch = {.fd = pair[0], .proto_ver = XBUS_PROTOCOL_VERSION};
    xb_reader r = {.fd = pair[1]};
    xb_submission s = {.module = "device", .op = "read", .deadline = xb_now_ms() + 5000};
    xbus_message notify = {.kind = XBUS_NOTIFY, .dst = "device", .op = "read"};
    xbus_code receipt = XBUS_ERR_INTERNAL;
    CHECK(!xb_tx_notify(&ch, &notify, 0, &receipt));
    for (s.ticket = 2; s.ticket <= 3; ++s.ticket) CHECK(!xb_submit_frame(&ch, &s));
    vector_step = 1;
    CHECK(xb_tx_pump(&ch) == s.deadline && vector_step == 4 && receipt == XBUS_OK);
    CHECK(read_id(&r, 1, 0) == 0);
    xb_tx_discard(&ch, 2); /* 半帧必须续写，第三帧仍可撤销。 */
    xb_tx_discard(&ch, 3);
    CHECK(ch.tx_bytes && atomic_load(&ch.writing));
    CHECK(!xb_tx_pump(&ch) && !ch.tx_bytes && !atomic_load(&ch.writing));
    CHECK(read_id(&r, 2, 0) == 2);
    vector_count = 0;
    for (s.ticket = 4; s.ticket < 36; ++s.ticket) CHECK(!xb_submit_frame(&ch, &s));
    CHECK(!xb_tx_pump(&ch) && vector_count == 2);
    for (unsigned i = 4; i < 36; ++i) CHECK(read_id(&r, i, 0) == i);
    s.ticket = 36;
    CHECK(!xb_submit_frame(&ch, &s));
    s.deadline = xb_now_ms() + 30;
    s.ticket = 37;
    CHECK(!xb_submit_frame(&ch, &s));
    while (xb_now_ms() < s.deadline) usleep(1000);
    CHECK(xb_tx_pump(&ch) < 0);
    CHECK(read_id(&r, 36, 0) == 36 && r.used == r.len);
    char extra;
    CHECK(recv(pair[1], &extra, 1, MSG_DONTWAIT) == -1 && errno == EAGAIN);
    xb_tx_discard(&ch, 0);
    CHECK(!ch.tx_bytes && !atomic_load(&ch.writing));
    close(pair[0]);
    close(pair[1]);
}

static void fair_queue(xbus_broker *b) {
    int pair[2];
    CHECK(!socketpair(AF_UNIX, SOCK_STREAM, 0, pair));
    xb_reader r = {.fd = pair[1]};
    xb_conn t = {.broker = b, .fd = pair[0], .proto_ver = XBUS_PROTOCOL_VERSION,
                 .policy = {.fair_quantum_bytes = 256, .control_weight = 2}};
    CHECK(!pthread_mutex_init(&t.qlock, NULL));
    char body[151];
    memset(body, ' ', sizeof body);
    body[0] = '1';
    body[150] = 0;
    xbus_message m = {.kind = XBUS_REQUEST, .op = "read", .body = body};
    /* 两个调用者故意碰撞同一个哈希桶。第二条流每轮可发送两个控制请求。 */
    for (unsigned i = 1; i <= 6; ++i) {
        m.req_id = i;
        if (i == 4) m.op = "stop";
        CHECK(!xb_conn_forward(&t, i < 4 ? 1 : 513, &m, 0, NULL));
    }
    xbus_message pong = {.kind = XBUS_PONG};
    CHECK(!xb_conn_send_control_message(&t, &pong));
    m.req_id = 7;
    CHECK(!xb_conn_forward(&t, 1, &m, 0, NULL));
    CHECK(xb_conn_flush(&t) == XB_FLUSH_EMPTY);
    const unsigned order[] = {1, 4, 5, 2, 6, 3, 0, 7};
    for (unsigned i = 0; i < 8; ++i) CHECK(read_id(&r, i + 1, 0) == order[i]);
    CHECK(!t.qcount && !t.qtail && !xb_out_backlog_bytes(b));

    /* 横跨多次向量发送和 owner 的 32 帧让出边界，逐条检查来源内顺序。 */
    m.op = "read";
    for (unsigned i = 0; i < 64; ++i) {
        m.req_id = i + 1;
        CHECK(!xb_conn_forward(&t, i < 32 ? 1 : 2, &m, 0, NULL));
    }
    CHECK(xb_conn_flush(&t) == XB_FLUSH_YIELD);
    CHECK(t.qcount == 32 && t.qtail && !t.qtail->next);
    unsigned seen[2] = {0};
    for (unsigned i = 0; i < 64; ++i) {
        if (i == 32) {
            CHECK(seen[0] >= 14 && seen[1] >= 14);
            CHECK(xb_conn_flush(&t) == XB_FLUSH_EMPTY);
        }
        uint64_t id = read_id(&r, i + 9, 0);
        unsigned caller = id > 32;
        CHECK(id == 32 * caller + ++seen[caller]);
    }
    CHECK(seen[0] == 32 && seen[1] == 32 && !xb_out_backlog_bytes(b));
    t.policy.queue_high_bytes = 400;
    t.policy.queue_low_bytes = 100;
    m.op = "read";
    for (unsigned i = 0; i < 2; ++i) CHECK(!xb_conn_forward(&t, 1, &m, 0, NULL));
    CHECK(t.backpressured && atomic_load(&b->pressure_on) == 1);
    CHECK(xb_conn_forward(&t, 2, &m, 0, NULL) == XBUS_ERR_UNAVAILABLE);
    CHECK(atomic_load(&b->pressure_rejected) == 1);
    m.op = "stop";
    CHECK(!xb_conn_forward(&t, 2, &m, 0, NULL));
    CHECK(!xb_conn_send_control_message(&t, &pong));
    CHECK(xb_conn_flush(&t) == XB_FLUSH_EMPTY);
    CHECK(!t.backpressured && atomic_load(&b->pressure_off) == 1);
    m.op = "read";
    CHECK(!xb_conn_forward(&t, 2, &m, 0, NULL));
    xb_conn_discard(&t);
    xb_out_pool_clear(&t);
    pthread_mutex_destroy(&t.qlock);
    close(pair[0]);
    close(pair[1]);
}

static void quota_and_expiry(xbus_broker *b) {
    xb_reactor *r = b->reactors;
    xb_conn a = {.broker = b, .owner = r, .framed = 1, .proto_ver = XBUS_PROTOCOL_VERSION};
    xb_conn z = {.broker = b, .owner = r + 1};
    xb_conn t = {.broker = b, .mid = 1, .proto_ver = XBUS_PROTOCOL_VERSION,
                 .policy = {.max_pending = 2, .max_pending_per_caller = 1, .fair_quantum_bytes = 256}};
    CHECK(!pthread_mutex_init(&a.qlock, NULL) && !pthread_mutex_init(&t.qlock, NULL));
    xb_pending *one = xb_pending_put(r, &a, 41, &t, 500);
    CHECK(one && !xb_pending_put(r + 1, &a, 42, &t, 500));
    CHECK(r[1].stats.caller_rejected == 1 && atomic_load(&t.pending_used) == 1);
    xb_pending *two = xb_pending_put(r + 1, &z, 43, &t, 500);
    CHECK(two && !xb_pending_put(r, &z, 44, &t, 500) && r->stats.module_rejected == 1);
    xb_transaction_cancel(&z, 43);
    CHECK(!atomic_load(&z.per_target[0]));
    xbus_message m = {.kind = XBUS_REQUEST, .op = "read", .req_id = one->key, .timeout_ms = 500};
    CHECK(!xb_conn_forward(&t, 1, &m, xb_now_ms() + 500, NULL));
    t.qhead->deadline = xb_now_ms() - 1;
    CHECK(xb_conn_flush(&t) == XB_FLUSH_EMPTY);
    CHECK(!t.qhead && !r->slots.live && !atomic_load(&a.per_target[0]));
    CHECK(!atomic_load(&t.pending_used) && r->stats.queue_expired == 1 && a.qcount == 1);
    xbus_message err = {0};
    CHECK(!xb_frame_decode_message((uint8_t *)a.qhead->data, a.qhead->len, &err, NULL));
    CHECK(err.error_code == XBUS_ERR_TIMEOUT && err.req_id == 41);
    xbus_message_free(&err);
    CHECK(xb_pending_put(r + 1, &a, 45, &t, 500));
    xb_transactions_disconnect(r + 1, &a);
    CHECK(!atomic_load(&a.per_target[0]) && !atomic_load(&t.pending_used));
    xb_conn_discard(&a);
    xb_out_pool_clear(&a);
    xb_out_pool_clear(&t);
    pthread_mutex_destroy(&a.qlock);
    pthread_mutex_destroy(&t.qlock);
}

static void backpressure(xbus_broker *b) {
    int pair[2];
    CHECK(!socketpair(AF_UNIX, SOCK_STREAM, 0, pair));
    xb_conn c = {.broker = b, .fd = pair[0], .policy.max_queue_bytes = 6};
    CHECK(!pthread_mutex_init(&c.qlock, NULL));
    fail_alloc = 1;
    CHECK(xb_conn_send_bytes(&c, "abcdef", 6) == XBUS_ERR_INTERNAL);
    CHECK(!xb_out_backlog_bytes(b) && !c.qhead);
    fail_alloc = 0;
    CHECK(!xb_conn_send_bytes(&c, "abcdef", 6));
    CHECK(xb_conn_flush(&c) == XB_FLUSH_BLOCKED && c.write_off == 2 && step == 3);
    CHECK(c.data_qbytes == 6 && xb_out_backlog_bytes(b) == 6);
    CHECK(xb_conn_send_bytes(&c, "x", 1) == XBUS_ERR_UNAVAILABLE);
    CHECK(xb_conn_flush(&c) == XB_FLUSH_EMPTY && !xb_out_backlog_bytes(b));
    char buf[6];
    CHECK(recv(pair[1], buf, 6, MSG_WAITALL) == 6 && !memcmp(buf, "abcdef", 6));
    CHECK(!xb_conn_send_bytes(&c, "abcdef", 6));
    CHECK(xb_conn_flush(&c) == XB_FLUSH_ERROR);
    pthread_mutex_lock(&c.qlock);
    CHECK(!xb_conn_enqueue_control_locked(&c, "error", 5));
    pthread_mutex_unlock(&c.qlock);
    xb_conn_discard(&c);
    CHECK(!c.data_qbytes && !xb_out_backlog_bytes(b));
    xb_out_pool_clear(&c);
    pthread_mutex_destroy(&c.qlock);
    close(pair[0]);
    close(pair[1]);
}

static void storm(xbus_broker *b) {
    xb_reactor *r = b->reactors;
    xb_conn t = {.policy.max_pending = 2048, .policy.max_streams = 1};
    uint32_t buckets[2 * XB_CALLER_BUCKETS] = {0};
    xb_conn a = {.broker = b, .owner = r, .async_routes = buckets};
    a.feat = t.feat = a.peer_feat = t.peer_feat = XBUS_FEAT_STREAM;
    long long now = (r->wheel.tick + 2) * XB_WHEEL_TICK_MS;
    for (unsigned i = 0; i < 2048; ++i) {
        xb_pending *p = xb_pending_put(r, &a, i, &t, 1);
        CHECK(p);
        p->expire_at = now;
        xb_pending_arm(r, p);
    }
    CHECK(!xb_pending_put(r + 1, &a, 1, &t, 1));
    CHECK(xb_pending_expire_batch(r, now, 256) && r->stats.expired == 256);
    xb_pending *next = &r->pending[r->wheel.cursor - 1];
    uint64_t old = next->key;
    xb_transaction_cancel(&a, next->caller_id);
    CHECK(!xb_pending_del(r, old));
    xb_pending *live = xb_pending_put(r, &a, 3000, &t, XB_TIMEOUT_INFINITE);
    CHECK(live && live->key != old && !xb_pending_del(r, old));
    while (xb_pending_expire_batch(r, now, 19)) {}
    CHECK(r->stats.expired == 2047 && r->stats.cancelled == 1 && r->slots.live == 1);
    CHECK(live->used && atomic_load(&t.pending_used) == 1);
    xb_pending *other = xb_pending_put(r + 1, &a, 3001, &t, 1000);
    xbus_message open = {.kind = XBUS_STREAM_OPEN};
    CHECK(other && !xb_flow_bind(live, &open, 0));
    CHECK(xb_flow_bind(other, &open, 0) == XBUS_ERR_UNAVAILABLE);
    CHECK(xb_pending_del(r, live->key));
    CHECK(!xb_flow_bind(other, &open, 0));
    xb_transactions_shutdown(b);
    CHECK(!atomic_load(&t.pending_used) && !atomic_load(&t.streams_used));
    for (unsigned i = 0; i < 2; ++i) {
        CHECK(!r[i].slots.live && !a.inflight[i].active_buckets && !t.inflight[i].target_head);
        for (unsigned k = 0; k < XB_WHEEL_BUCKETS; ++k) CHECK(!r[i].wheel.heads[k]);
    }
}

int main(void) {
    xbus_broker *b = xbus_broker_create();
    CHECK(b && !xbus_broker_set_reactors(b, 2));
    CHECK(!xbus_broker_set_scheduler(b, XBUS_LEAST_CONNECTIONS));
    xb_conn first = {.owner = b->reactors};
    xb_connections_add(&b->connections, &first);
    CHECK(xb_select_reactor_locked(b) == b->reactors + 1);
    xb_connections_remove(&b->connections, &first);
    backpressure(b);
    storm(b);
    client_batch();
    fair_queue(b);
    quota_and_expiry(b);
    struct xb_rate_bucket bucket = {0};
    CHECK(xb_rate_take(&bucket, 1, 2, 1, 1000));
    CHECK(!xb_rate_take(&bucket, 1, 2, 1, 1200));
    CHECK(!xb_rate_take(&bucket, 1, 2, 1, 1499));
    CHECK(xb_rate_take(&bucket, 1, 2, 1, 1500));
    CHECK(xb_rate_take(&bucket, 65, 2, 1, 1500));
    CHECK(!xb_rate_take(&bucket, 65, 2, 1, 1500));
    xbus_broker_destroy(b);
}
