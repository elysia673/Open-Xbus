/* 使用真实回环 HTTP/UDP 监听。只有 Unix 后端 connect 由 socketpair 替换。 */
#include "bus_internal.h"
#include <sys/socket.h>
#include <fcntl.h>
#include <unistd.h>
#include <string.h>
#include <stdlib.h>

static pthread_mutex_t attach_lock = PTHREAD_MUTEX_INITIALIZER;
static xbus_broker *broker;

void prepare_stream_gateway(xbus_broker *b) {
    /* socketpair 由测试线程动态接入，必须经 inbox 交给 reactor。
     * 单 reactor 仅支持 serve 前预接入或在事件循环自身 accept。 */
    if (b->reactor_count == 1 && xbus_broker_set_reactors(b, 2) != XBUS_OK) abort();
    broker = b;
    /* listen_http/udp 需要一个已初始化的本地地址。此处没有可供清理的路径。 */
    strcpy(b->path, "/dev/null/xbus-stream-fixture");
    atomic_store(&b->running, 1);
}

xbus_code gateway_connect_pair(const char *path, int *fd, long long deadline) {
    (void)path;
    int pair[2];
    while (!atomic_load(&broker->serve_active)) {
        if (xb_now_ms() >= deadline) return XBUS_ERR_TIMEOUT;
        usleep(1000);
    }
    if (socketpair(AF_UNIX, SOCK_STREAM, 0, pair)) return XBUS_ERR_UNAVAILABLE;
    /* 进程测试只通过 dup2 传递客户端一端，子进程不能同时持有 Broker 端。 */
    if (fcntl(pair[0], F_SETFD, FD_CLOEXEC) < 0 || fcntl(pair[1], F_SETFD, FD_CLOEXEC) < 0 ||
        xb_set_nonblock(pair[0])) {
        close(pair[0]);
        close(pair[1]);
        return XBUS_ERR_UNAVAILABLE;
    }
    xb_set_nosigpipe(pair[0]);
    pthread_mutex_lock(&attach_lock);
    xb_broker_add_conn(broker, pair[1], XB_TRANSPORT_UNIX);
    pthread_mutex_unlock(&attach_lock);
    *fd = pair[0];
    return XBUS_OK;
}
