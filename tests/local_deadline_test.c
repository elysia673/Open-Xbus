/* 除连接建立和 MQTT 传输以外，使用真实 Broker、帧和模块线程。 */
#include "channel_internal.h"
#include "bus_local.h"

#include <errno.h>
#include <stdio.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

#define CHECK(condition) do { if (!(condition)) { \
    fprintf(stderr, "line %d: %s\n", __LINE__, #condition); return 1; \
} } while (0)

static xbus_broker *broker;
static int stalled_fd = -1;
static int peers[4], next_peer;

static void *serve(void *arg) {
    xbus_broker_serve(arg);
    return NULL;
}
static atomic_int blocked, release_handler, effects, forwards;
static atomic_uint last_budget;

/* 发送缓冲区小于一帧，强制覆盖短写、等可写和续传。 */
static unsigned char received[XBUS_MAX_MESSAGE];

static void *slow_reader(void *arg) {
    int fd = *(int *)arg;
    size_t off = 0;
    usleep(20000);
    while (off < sizeof(received)) {
        ssize_t n = recv(fd, received + off, sizeof(received) - off, 0);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) return NULL;
        off += (size_t)n;
    }
    return received;
}

static int check_send_deadline(void) {
    static unsigned char frame[XBUS_MAX_MESSAGE];
    for (size_t i = 0; i < sizeof(frame); ++i) frame[i] = (unsigned char)(i % 251);
    int pair[2], capacity = 4096;
    CHECK(socketpair(AF_UNIX, SOCK_STREAM, 0, pair) == 0);
    CHECK(setsockopt(pair[0], SOL_SOCKET, SO_SNDBUF, &capacity, sizeof(capacity)) == 0);
    xb_set_nonblock(pair[0]);
    xb_set_nosigpipe(pair[0]);
    pthread_t reader;
    CHECK(pthread_create(&reader, NULL, slow_reader, &pair[1]) == 0);
    int rc = xb_send_frame_dl(pair[0], frame, sizeof(frame), 2000);
    shutdown(pair[0], SHUT_WR);
    void *result = NULL;
    CHECK(pthread_join(reader, &result) == 0);
    CHECK(rc == XBUS_OK && result == received && !memcmp(frame, received, sizeof(frame)));
    close(pair[0]);
    close(pair[1]);

    /* 对端不读，写超时必须保留致命错误语义，不能复用可能已经写入半帧的流。 */
    CHECK(socketpair(AF_UNIX, SOCK_STREAM, 0, pair) == 0);
    xb_set_nonblock(pair[0]);
    xb_set_nosigpipe(pair[0]);
    ssize_t n;
    do {
        n = send(pair[0], frame, 1024, 0);
    } while (n > 0 || (n < 0 && errno == EINTR));
    CHECK(n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK));
    long long start = xb_now_ms();
    CHECK(xb_send_frame_dl(pair[0], frame, sizeof(frame), 40) == XBUS_ERR_PROTOCOL);
    long long elapsed = xb_now_ms() - start;
    CHECK(elapsed >= 35 && elapsed < 1000);
    close(pair[1]);
    CHECK(xb_send_frame_dl(pair[0], frame, 1, 1000) == XBUS_ERR_UNAVAILABLE);
    close(pair[0]);
    return 0;
}

xbus_code test_connect_pair(const char *path, int *out, long long deadline) {
    int pair[2];
    if (deadline <= xb_now_ms()) return XBUS_ERR_TIMEOUT;
    if (strcmp(path, "pressure") == 0) {
        char ack[96];
        int capacity = 4096;
        int n = snprintf(ack, sizeof(ack), "{\"ok\":true,\"feat\":%u}",
                         XBUS_FEAT_STREAM | XBUS_FEAT_CLOSED_VERBS);
        if (socketpair(AF_UNIX, SOCK_STREAM, 0, pair)) return XBUS_ERR_UNAVAILABLE;
        CHECK(!setsockopt(pair[0], SOL_SOCKET, SO_SNDBUF, &capacity, sizeof(capacity)));
        CHECK(!xb_set_nonblock(pair[0]) && !xb_set_nonblock(pair[1]));
        xb_set_nosigpipe(pair[0]);
        CHECK(xb_send_line_dl(pair[1], ack, (size_t)n, 1000) == XBUS_OK);
        *out = pair[0];
        stalled_fd = pair[1];
        return XBUS_OK;
    }
    if (strcmp(path, "stall") != 0) {
        if (next_peer == 4) return XBUS_ERR_UNAVAILABLE;
        *out = peers[next_peer++];
        return XBUS_OK;
    }
    if (socketpair(AF_UNIX, SOCK_STREAM, 0, pair)) return XBUS_ERR_UNAVAILABLE;
    *out = pair[0];
    xb_set_nonblock(*out);
    xb_set_nosigpipe(*out);
    stalled_fd = pair[1]; /* 不返回握手 ACK */
    return XBUS_OK;
}

typedef struct {
    xbus_channel *ch;
    xbus_message msg;
    xbus_code rc;
} write_op;

static void *write_frame(void *arg) {
    write_op *op = arg;
    op->rc = xbus_channel_write(op->ch, &op->msg);
    return NULL;
}

static int wait_writers(xbus_channel *ch, unsigned waiting) {
    long long until = xb_now_ms() + 2000;
    do {
        pthread_mutex_lock(&ch->wlock);
        int ready = ch->writing && ch->write_waiters == waiting;
        pthread_mutex_unlock(&ch->wlock);
        if (ready) return 1;
        usleep(1000);
    } while (xb_now_ms() < until);
    return 0;
}

/* 让 DATA 在短写中占住通道。并发 WINDOW 必须能限时退出、被唤醒或随 close 退出。 */
static int check_writer_handoff(int closing) {
    xbus_channel *ch = NULL;
    CHECK(xbus_client_open("pressure", "client", &ch) == XBUS_OK);
    xb_reader peer = {.fd = stalled_fd};
    char *hello;
    CHECK(xb_reader_read(&peer, &hello, 1000) == XBUS_OK);
    static char body[XBUS_STREAM_CHUNK];
    write_op data = {.ch = ch, .msg = {.kind = XBUS_STREAM_DATA, .req_id = 1,
                     .body = body, .chunk_len = sizeof(body)}};
    write_op window = {.ch = ch, .msg = {.kind = XBUS_STREAM_WINDOW, .req_id = 1,
                       .stream_value = XBUS_STREAM_CHUNK}};
    pthread_t first, second;
    CHECK(!pthread_create(&first, NULL, write_frame, &data));
    CHECK(wait_writers(ch, 0));
    CHECK(!pthread_create(&second, NULL, write_frame, &window));
    CHECK(wait_writers(ch, 1));
    if (closing) {
        xbus_channel_close(ch);
    } else {
        xbus_message extra = {.kind = XBUS_STREAM_WINDOW, .req_id = 1, .stream_value = 1};
        long long start = xb_now_ms();
        CHECK(xb_channel_send(ch, &extra, start + 40) == XBUS_ERR_TIMEOUT);
        long long elapsed = xb_now_ms() - start;
        CHECK(elapsed >= 35 && elapsed < 1000 && !extra.sequence);
        for (unsigned i = 1; i <= 2; ++i) {
            const uint8_t *frame;
            size_t len;
            xbus_message msg = {0};
            CHECK(xb_reader_read_frame(&peer, &frame, &len, 2000) == XBUS_OK);
            CHECK(xb_frame_decode_message(frame, len, &msg, NULL) == XBUS_OK);
            CHECK(msg.sequence == i && msg.kind == (i == 1 ? XBUS_STREAM_DATA : XBUS_STREAM_WINDOW));
            xbus_message_free(&msg);
        }
    }
    CHECK(!pthread_join(first, NULL) && !pthread_join(second, NULL));
    if (closing) CHECK(data.rc == XBUS_ERR_UNAVAILABLE && window.rc == XBUS_ERR_CLOSED);
    else {
        CHECK(data.rc == XBUS_OK && window.rc == XBUS_OK);
        xbus_channel_close(ch);
    }
    close(stalled_fd);
    return 0;
}

static int business(xbus_request *req) {
    if (req->kind == XBUS_NOTIFY) {
        atomic_store(&blocked, 1);
        while (!atomic_load(&release_handler)) usleep(1000);
        return 0;
    }
    atomic_store(&last_budget, req->timeout_ms);
    if (req->operation_id) atomic_fetch_add(&effects, 1);
    return xbus_request_set_body(req, "{\"ok\":true}");
}

static int call(xbus_channel *ch, const char *target, const char *id, int budget) {
    xbus_message req = {0}, rep = {0};
    int rc = xbus_message_request(&req, target, "execute", "{}");
    if (!rc && id) rc = xbus_message_set_operation(&req, id, "mqtt:unit");
    if (!rc) rc = xbus_channel_call(ch, &req, budget, &rep);
    if (!rc) rc = rep.error_code;
    if (!rc && (!rep.body || strcmp(rep.body, "{\"ok\":true}"))) rc = XBUS_ERR_PROTOCOL;
    xbus_message_free(&req);
    xbus_message_free(&rep);
    return rc;
}

static int relay(xbus_request *req) {
    if (!req->operation_id || !req->operation_source || strcmp(req->operation_source, "mqtt:unit"))
        return XBUS_ERR_INVALID_ARG;
    int rc = call(req->user, "device", req->operation_id, (int)req->timeout_ms);
    if (rc) return rc;
    /* 设备已经执行成功，第一次回复在代理侧丢失。 */
    if (atomic_fetch_add(&forwards, 1) == 0) return XBUS_ERR_TIMEOUT;
    return xbus_request_set_body(req, "{\"ok\":true}");
}

int main(int argc, char **argv) {
    CHECK(check_send_deadline() == 0);
    CHECK(check_writer_handoff(0) == 0);
    CHECK(check_writer_handoff(1) == 0);
    xbus_channel *client = NULL, *target = NULL, *proxy = NULL, *downstream = NULL;
    broker = xbus_broker_create();
    CHECK(broker);
    if (argc > 1 && !strcmp(argv[1], "4")) CHECK(xbus_broker_set_reactors(broker, 4) == XBUS_OK);
    /* 在 serve 接管连接表之前准备四个端点，避免跨线程修改事件订阅。 */
    for (int i = 0; i < 4; ++i) {
        int pair[2];
        CHECK(socketpair(AF_UNIX, SOCK_STREAM, 0, pair) == 0);
        peers[i] = pair[0];
        CHECK(xb_set_nonblock(peers[i]) == 0);
        xb_set_nosigpipe(peers[i]);
        xb_broker_add_conn(broker, pair[1], XB_TRANSPORT_UNIX);
    }
    atomic_store(&broker->running, 1);
    pthread_t loop;
    CHECK(pthread_create(&loop, NULL, serve, broker) == 0);
    long long start = xb_now_ms();
    CHECK(xb_client_reopen("stall", "client", 40, &client) == XBUS_ERR_TIMEOUT);
    CHECK(!client && xb_now_ms() - start < 1000 && xb_reconnect_count() == 0);
    close(stalled_fd);
    CHECK(xb_client_reopen("pair", "client", 1000, &client) == XBUS_OK);
    CHECK(xb_reconnect_count() == 1);
    CHECK(xbus_client_open("pair", "join", &downstream) == XBUS_OK);

    xbus_module mod = XBUS_MODULE_INIT;
    mod.name = "device";
    mod.verbs = XBUS_VERB_EXECUTE;
    mod.handler = business;
    mod.no_watch = 1; /* 普通 no_watch 模块仍应去重 */
    CHECK(xbus_module_open("pair", &mod, &target) == XBUS_OK);
    const char *ops[] = {"execute"};
    CHECK(xbus_channel_register(target, XBUS_VERB_EXECUTE, ops, 1, 2000) == XBUS_OK);
    mod.name = "relay";
    mod.handler = relay;
    mod.user = downstream;
    CHECK(xb_proxy_open("pair", &mod, &proxy) == XBUS_OK);
    CHECK(call(client, "relay", "same", 2000) == XBUS_ERR_TIMEOUT);
    CHECK(call(client, "relay", "same", 2000) == XBUS_OK);
    CHECK(atomic_load(&forwards) == 2 && atomic_load(&effects) == 1);

    xbus_message msg = {0};
    CHECK(xbus_message_notify(&msg, "device", "execute", "{}") == XBUS_OK);
    CHECK(xbus_channel_write(client, &msg) == XBUS_OK);
    xbus_message_free(&msg);
    for (int i = 0; i < 1000 && !atomic_load(&blocked); i++) usleep(1000);
    CHECK(atomic_load(&blocked));
    CHECK(call(client, "device", "queued", 40) == XBUS_ERR_TIMEOUT);
    usleep(30000);
    atomic_store(&release_handler, 1);
    /* 同一连接的后续回复证明前面的过期帧已经被消费。 */
    CHECK(call(client, "device", NULL, 2000) == XBUS_OK);
    CHECK(atomic_load(&effects) == 1);
    CHECK(call(client, "device", "queued", 2000) == XBUS_OK && atomic_load(&effects) == 2);
    CHECK(call(client, "device", NULL, -1) == XBUS_OK);
    CHECK(atomic_load(&last_budget) == XB_TIMEOUT_INFINITE);
    xbus_message health = {0}, reply = {0};
    CHECK(xbus_message_request(&health, "bus", "read", "{\"target\":\"health\"}") == XBUS_OK);
    CHECK(xbus_channel_call(client, &health, 2000, &reply) == XBUS_OK && reply.body);
    cJSON *view = cJSON_Parse(reply.body);
    CHECK(cJSON_GetNumberValue(cJSON_GetObjectItemCaseSensitive(view, "local_reconnects")) == 1);
    CHECK(cJSON_GetNumberValue(cJSON_GetObjectItemCaseSensitive(view, "dedup_hits")) == 1);
    CHECK(cJSON_GetNumberValue(cJSON_GetObjectItemCaseSensitive(view, "dedup_lookups")) == 3);
    CHECK(cJSON_GetNumberValue(cJSON_GetObjectItemCaseSensitive(view, "dedup_bytes")) > 0);
    CHECK(cJSON_GetNumberValue(cJSON_GetObjectItemCaseSensitive(view, "dedup_hit_rate")) > 0.33);
    cJSON_Delete(view);
    xbus_message_free(&health);
    xbus_message_free(&reply);
    xbus_channel_close(proxy);
    xbus_channel_close(target);
    xbus_channel_close(downstream);
    xbus_channel_close(client);
    xbus_broker_stop(broker);
    pthread_join(loop, NULL);
    xbus_broker_destroy(broker);
    CHECK(xb_operation_stats_get().bytes == 0);
    return 0;
}
