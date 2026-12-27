/* 用 socketpair 驱动真实 broker 事件循环，不需要文件系统监听。 */
#include "bus_internal.h"

#include <stdio.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>
#ifdef __linux__
#include <dirent.h>
#endif

#define CHECK(x) do { if (!(x)) { fprintf(stderr, "%d: %s\n", __LINE__, #x); return 1; } } while (0)

static void *serve(void *arg) {
    xbus_broker_serve(arg);
    return NULL;
}

#ifdef __linux__
static int threads(void) {
    DIR *dir = opendir("/proc/self/task");
    if (!dir) return -1;
    struct dirent *e;
    int n = 0;
    while ((e = readdir(dir)) != NULL) if (e->d_name[0] != '.') ++n;
    closedir(dir);
    return n;
}
#endif

static int wait_count(xbus_broker *b, unsigned expected) {
    xbus_broker_stats st;
    for (int i = 0; i < 300; ++i) {
        if (xbus_broker_stats_get(b, &st) == XBUS_OK && st.conns == expected) return 1;
        usleep(10000);
    }
    return 0;
}

int main(int argc, char **argv) {
    unsigned reactors = argc > 1 && !strcmp(argv[1], "4") ? 4 : 1;
    xbus_broker *b = xbus_broker_create();
    CHECK(b != NULL && b->reactor_count == 1);
    CHECK(xbus_broker_set_reactors(b, 0) == XBUS_ERR_INVALID_ARG);
    CHECK(xbus_broker_set_reactors(b, XBUS_BROKER_MAX_REACTORS + 1) == XBUS_ERR_INVALID_ARG);
    CHECK(xbus_broker_set_reactors(b, reactors) == XBUS_OK);
    CHECK(b->reactor_count == reactors);
#ifdef __linux__
    int before = threads();
    CHECK(before > 0);
    for (unsigned i = 0; i < reactors; ++i) CHECK(b->reactors[i].epfd >= 0);
#endif
    int fd[XB_CONNS_MAX + 1];
    for (size_t i = 0; i <= XB_CONNS_MAX; ++i) {
        int pair[2], size = 4096;
        CHECK(socketpair(AF_UNIX, SOCK_STREAM, 0, pair) == 0);
        CHECK(setsockopt(pair[1], SOL_SOCKET, SO_SNDBUF, &size, sizeof(size)) == 0);
        fd[i] = pair[0];
        xb_set_nosigpipe(fd[i]);
        CHECK(xb_set_nonblock(fd[i]) == 0);
        xb_broker_add_conn(b, pair[1], XB_TRANSPORT_UNIX);
    }
    CHECK(b->connections.count == XB_CONNS_MAX);
    CHECK(xbus_broker_set_reactors(b, 2) == XBUS_ERR_INVALID_STATE);
    for (int i = 0; i < b->connections.count; ++i)
        CHECK(b->connections.entries[i]->owner == &b->reactors[i % reactors]);
    /* 写缓冲区小于整帧，分别覆盖续写与一直不读。 */
    static char body[60000], buf[60000];
    for (size_t i = 0; i < sizeof(body); ++i) body[i] = (char)(i % 251);
    /* 预留成功后编码失败也必须返还预算，不能留下半个队列项。 */
    xbus_message bad_version = {.kind = XBUS_NOTIFY};
    b->connections.entries[0]->proto_ver = XBUS_FRAME_VERSION + 1;
    CHECK(xb_conn_send_message(b->connections.entries[0], &bad_version) == XBUS_ERR_PROTOCOL);
    CHECK(!b->connections.entries[0]->qcount && !xb_out_backlog_bytes(b));
    b->connections.entries[0]->proto_ver = XBUS_FRAME_VERSION;
    /* 首次向量写跨过首帧，停在第二帧中间，续写时逐字节校验拼接内容。 */
    CHECK(xb_conn_send_bytes(b->connections.entries[0], body, 1234) == XBUS_OK);
    CHECK(xb_conn_send_bytes(b->connections.entries[0], body + 1234, 44000) == XBUS_OK);
    CHECK(xb_conn_send_bytes(b->connections.entries[0], body + 45234, sizeof(body) - 45234) == XBUS_OK);
    CHECK(xb_conn_send_bytes(b->connections.entries[1], body, sizeof(body)) == XBUS_OK);
    b->connections.entries[3]->open_until = xb_now_ms();
    /* 超过单轮 32 帧 的配额。队列续传不能依赖对端再次发送数据。 */
    for (int i = 0; i < 80; ++i)
        CHECK(xb_conn_send_bytes(b->connections.entries[4], body + i, 1) == XBUS_OK);
    const char hs[] = "{\"xbus\":1,\"feat\":32,\"role\":\"client\",\"name\":\"fast\"}\n";
    CHECK(xb_send_frame_dl(fd[XB_CONNS_MAX], hs, sizeof(hs) - 1, 500) == XBUS_OK);
    pthread_t t;
    atomic_store(&b->running, 1);
    CHECK(pthread_create(&t, NULL, serve, b) == 0);
    /* 单次 send 内含超过两轮读取配额的空行，后面没有额外的可读事件。 */
    char line[256];
    memset(line, '\n', 80);
    memcpy(line + 80, hs, sizeof(hs) - 1);
    CHECK(xb_send_frame_dl(fd[2], line, 80 + sizeof(hs) - 1, 500) == XBUS_OK);
    xb_reader reader = {.fd = fd[2]};
    char *ack;
    CHECK(xb_reader_read(&reader, &ack, 500) == XBUS_OK && strstr(ack, "\"ok\":true"));
#ifdef __linux__
    CHECK(threads() == before + (int)reactors);
#endif
    size_t queued = 0;
    long long until = xb_now_ms() + 500;
    while (queued < 80 && xb_now_ms() < until) {
        ssize_t n = recv(fd[4], buf + queued, 80 - queued, 0);
        if (n > 0) queued += (size_t)n;
        else usleep(1000);
    }
    CHECK(queued == 80 && !memcmp(body, buf, queued));
    /* 读到字节和发送端归还预算之间存在调度窗口。 */
    while (xb_out_backlog_bytes(b) > 2 * sizeof(body) - 1234 && xb_now_ms() < until) usleep(1000);
    CHECK(xb_out_backlog_bytes(b) == 2 * sizeof(body) - 1234);
    xb_reader rejected = {.fd = fd[XB_CONNS_MAX]};
    snprintf(line, sizeof(line), "\"code\":%d", XBUS_ERR_UNAVAILABLE);
    CHECK(xb_reader_read(&rejected, &ack, 500) == XBUS_OK && strstr(ack, line));
    xb_reader expired = {.fd = fd[3]};
    snprintf(line, sizeof(line), "\"code\":%d", XBUS_ERR_TIMEOUT);
    CHECK(xb_reader_read(&expired, &ack, 500) == XBUS_OK && strstr(ack, line));
    CHECK(xb_reader_read(&expired, &ack, 500) == XBUS_ERR_CLOSED);
    size_t off = 0;
    long long end = xb_now_ms() + 800;
    while (off < sizeof(buf) && xb_now_ms() < end) {
        ssize_t n = recv(fd[0], buf + off, sizeof(buf) - off, 0);
        if (n > 0) off += (size_t)n;
        else usleep(1000);
    }
    CHECK(off == sizeof(body) && !memcmp(body, buf, off));
    CHECK(xb_send_frame_dl(fd[2], "XB", 2, 500) == XBUS_OK);
    CHECK(wait_count(b, XB_CONNS_MAX - 3));
    CHECK(xb_out_backlog_bytes(b) == 0);
    /* 半帧连接先发错误再关闭，正常接收完大帧的连接仍可握手。 */
    const uint8_t *frame;
    size_t len;
    CHECK(xb_reader_read_frame(&reader, &frame, &len, 500) == XBUS_OK);
    CHECK(xb_reader_read_frame(&reader, &frame, &len, 500) == XBUS_ERR_CLOSED);
    CHECK(xb_send_frame_dl(fd[0], hs, sizeof(hs) - 1, 500) == XBUS_OK);
    CHECK(shutdown(fd[0], SHUT_WR) == 0);
    reader.fd = fd[0];
    CHECK(xb_reader_read(&reader, &ack, 500) == XBUS_OK && strstr(ack, "\"ok\":true"));
    CHECK(xb_reader_read(&reader, &ack, 500) == XBUS_ERR_CLOSED);
    for (size_t i = 0; i <= XB_CONNS_MAX; ++i) close(fd[i]);
    CHECK(wait_count(b, 0));
    xbus_broker_stop(b);
    pthread_join(t, NULL);
    xbus_broker_destroy(b);
    return 0;
}
