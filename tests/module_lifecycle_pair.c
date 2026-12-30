/* 预建独立连接，避免在 Broker 的事件循环外并发修改连接表。 */
#include "bus_internal.h"

#include <stdlib.h>
#include <fcntl.h>
#include <sys/socket.h>
#include <unistd.h>

enum { peer_count = 32 };
static int peers[peer_count];
static atomic_int next_peer;
static atomic_int fail_next;

int lifecycle_pair(xbus_broker *broker) {
    int pair[2];
    if (socketpair(AF_UNIX, SOCK_STREAM, 0, pair) || xb_set_nonblock(pair[0])) abort();
    if (fcntl(pair[0], F_SETFD, FD_CLOEXEC) || fcntl(pair[1], F_SETFD, FD_CLOEXEC)) abort();
    xb_set_nosigpipe(pair[0]);
    xb_broker_add_conn(broker, pair[1], XB_TRANSPORT_UNIX);
    atomic_store(&broker->running, 1);
    return pair[0];
}

void lifecycle_prepare(xbus_broker *broker) {
    /* 在 serve 启动前创建的连接先闲置于夹具中，后续用例才交给客户端。
     * 插桩构建下排在末尾的连接可能等待超过 5 秒，按整项测试时限预留。
     * 实际调用方仍使用原握手预算，运行时 accept 的连接不受影响。 */
    int first = broker->connections.count;
    for (int i = 0; i < peer_count; ++i) peers[i] = lifecycle_pair(broker);
    if (broker->connections.count != first + peer_count) abort();
    long long until = xb_now_ms() + 20000;
    for (int i = first; i < broker->connections.count; ++i)
        broker->connections.entries[i]->open_until = until;
}

int lifecycle_connections(void) { return atomic_load(&next_peer); }

void lifecycle_fail_next(void) { atomic_store(&fail_next, 1); }

xbus_code lifecycle_connect(const char *path, int *out, long long deadline) {
    (void)path;
    (void)deadline;
    if (atomic_exchange(&fail_next, 0)) return XBUS_ERR_UNAVAILABLE;
    int i = atomic_fetch_add(&next_peer, 1);
    if (i >= peer_count) abort();
    *out = peers[i];
    return XBUS_OK;
}

void lifecycle_cleanup(void) {
    for (int i = atomic_load(&next_peer); i < peer_count; ++i) close(peers[i]);
}
