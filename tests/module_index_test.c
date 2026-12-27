/* 用真实握手和按名投递覆盖 FNV-1a 冲突、跨表尾删除和重新注册。 */
#include "bus_internal.h"

#include <stdio.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

#define CHECK(x) do { if (!(x)) { fprintf(stderr, "%d: %s\n", __LINE__, #x); return 1; } } while (0)

static void *serve(void *arg) {
    xbus_broker_serve(arg);
    return NULL;
}

static int handshake(int fd, const char *role, const char *name) {
    char line[256], *ack;
    xb_reader r = {.fd = fd};
    int n = snprintf(line, sizeof(line),
                     "{\"xbus\":1,\"feat\":32,\"role\":\"%s\",\"name\":\"%s\",\"verbs\":[\"read\"],\"ops\":[\"read\"]}",
                     role, name);
    if (xb_send_line_dl(fd, line, (size_t)n, 1000) != XBUS_OK ||
        xb_reader_read(&r, &ack, 1000) != XBUS_OK) return XBUS_ERR_PROTOCOL;
    if (strstr(ack, "\"ok\":true")) return XBUS_OK;
    int code;
    const char *field = strstr(ack, "\"code\":");
    return field && sscanf(field, "\"code\":%d", &code) == 1 ? code : XBUS_ERR_PROTOCOL;
}

static int delivered(int from, const char *name, uint32_t mid, int to) {
    xbus_message msg = {0};
    uint8_t buf[256];
    const uint8_t *frame;
    size_t len;
    xb_reader r = {.fd = to};
    if (xbus_message_notify(&msg, name, "read", "{}") != XBUS_OK) return 0;
    msg.dst_id = mid;
    int ok = xb_frame_encode_message(&msg, buf, sizeof(buf), &len) == XBUS_OK &&
             xb_send_frame_dl(from, buf, len, 1000) == XBUS_OK &&
             xb_reader_read_frame(&r, &frame, &len, 1000) == XBUS_OK;
    xbus_message_free(&msg);
    return ok;
}

static int wait_conns(xbus_broker *b, unsigned count) {
    xbus_broker_stats stats;
    for (int i = 0; i < 1000; ++i) {
        if (xbus_broker_stats_get(b, &stats) == XBUS_OK && stats.conns == count) return 1;
        usleep(1000);
    }
    return 0;
}

int main(void) {
    enum { CLIENT = XB_MODULES_MAX, RETRY, EXTRA, EARLY, COUNT };
    int fd[COUNT];
    xbus_broker *b = xbus_broker_create();
    CHECK(b);
    for (int i = 0; i < COUNT; ++i) {
        int pair[2];
        CHECK(socketpair(AF_UNIX, SOCK_STREAM, 0, pair) == 0);
        fd[i] = pair[0];
        xb_set_nosigpipe(fd[i]);
        CHECK(xb_set_nonblock(fd[i]) == 0);
        xb_broker_add_conn(b, pair[1], XB_TRANSPORT_UNIX);
    }
    pthread_t loop;
    atomic_store(&b->running, 1);
    CHECK(pthread_create(&loop, NULL, serve, b) == 0);
    CHECK(handshake(fd[CLIENT], "client", "sender") == XBUS_OK);
    CHECK(handshake(fd[EARLY], "client", "mod213") == XBUS_OK);

    /* mod79、mod213、mod367 的起点都是 127，mod16 的起点是 0。
     * 删除 127 时必须跳过在原位的 mod16，再把槽 1 的 mod213 回移到 127。 */
    const char *names[] = {"mod79", "mod16", "mod213", "mod367"};
    for (int i = 0; i < 4; ++i) CHECK(handshake(fd[i], "module", names[i]) == XBUS_OK);
    close(fd[EARLY]);
    CHECK(wait_conns(b, COUNT - 1));
    CHECK(handshake(fd[RETRY], "client", "mod213") == XBUS_ERR_NAME_TAKEN);
    close(fd[0]);
    CHECK(wait_conns(b, COUNT - 2));
    pthread_mutex_lock(&b->lock);
    int compacted = b->modules.by_name[127] == b->modules.entries[1] &&
                    b->modules.by_name[0] == b->modules.entries[0] &&
                    b->modules.by_name[1] == b->modules.entries[2] && !b->modules.by_name[2];
    pthread_mutex_unlock(&b->lock);
    CHECK(compacted);
    CHECK(handshake(fd[RETRY], "module", "mod367") == XBUS_ERR_NAME_TAKEN);
    for (int i = 1; i < 4; ++i) CHECK(delivered(fd[CLIENT], names[i], 0, fd[i]));
    CHECK(handshake(fd[RETRY], "module", "mod79") == XBUS_OK);
    CHECK(delivered(fd[CLIENT], "mod79", 0, fd[RETRY]));

    char listed[XB_MODULES_MAX][XB_NAME_MAX + 1];
    CHECK(xbus_broker_modules(b, listed[0], sizeof(listed[0]), XB_MODULES_MAX) == 4);
    for (int i = 0; i < 4; ++i) CHECK(!strcmp(listed[i], names[(i + 1) % 4]));

    for (int i = 4; i < XB_MODULES_MAX; ++i) {
        char name[24];
        snprintf(name, sizeof(name), "extra%d", i);
        CHECK(handshake(fd[i], "module", name) == XBUS_OK);
    }
    CHECK(handshake(fd[EXTRA], "module", "overflow") == XBUS_ERR_UNAVAILABLE);
    CHECK(delivered(fd[CLIENT], "mod367", 0, fd[3]));
    close(fd[2]);
    CHECK(wait_conns(b, COUNT - 3));
    CHECK(handshake(fd[EXTRA], "module", "overflow") == XBUS_OK);
    CHECK(delivered(fd[CLIENT], "overflow", 0, fd[EXTRA]));
    CHECK(delivered(fd[CLIENT], "mod79", 0, fd[RETRY]));
    /* 第 3 个槽的下一代编号为 67，编号 2 仍指向原实例。 */
    CHECK(delivered(fd[CLIENT], "unused", 2, fd[1]));
    /* method_id 已解析为 read，但同时出现不匹配的操作名。 */
    xbus_message bad = {.kind = XBUS_REQUEST, .dst_id = 2, .op = "write", .method_id = 1,
                        .req_id = 123};
    uint8_t data[256];
    size_t len;
    CHECK(xb_frame_encode_message(&bad, data, sizeof(data), &len) == XBUS_OK);
    CHECK(xb_send_frame_dl(fd[CLIENT], data, len, 1000) == XBUS_OK);
    xb_reader reader = {.fd = fd[CLIENT]};
    const uint8_t *frame;
    xbus_message reply = {0};
    CHECK(xb_reader_read_frame(&reader, &frame, &len, 1000) == XBUS_OK);
    CHECK(xb_frame_decode_message(frame, len, &reply, NULL) == XBUS_OK);
    CHECK(reply.req_id == 123 && reply.error_code == XBUS_ERR_PROTOCOL);
    xbus_message_free(&reply);
    /* 槽位复用后旧地址不能投递到 overflow。 */
    bad = (xbus_message){.kind = XBUS_REQUEST, .dst_id = 3, .op = "read", .req_id = 124};
    CHECK(xb_frame_encode_message(&bad, data, sizeof(data), &len) == XBUS_OK);
    CHECK(xb_send_frame_dl(fd[CLIENT], data, len, 1000) == XBUS_OK);
    CHECK(xb_reader_read_frame(&reader, &frame, &len, 1000) == XBUS_OK);
    CHECK(xb_frame_decode_message(frame, len, &reply, NULL) == XBUS_OK);
    CHECK(reply.req_id == 124 && reply.error_code == XBUS_ERR_NO_TARGET);
    xbus_message_free(&reply);
    CHECK(delivered(fd[CLIENT], "unused", XB_MODULES_MAX + 3, fd[EXTRA]));
    for (int i = 1; i <= EXTRA; ++i) if (i != 2) close(fd[i]);
    CHECK(wait_conns(b, 0));
    xbus_broker_stop(b);
    pthread_join(loop, NULL);
    xbus_broker_destroy(b);
    return 0;
}
