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
    for (int i = 0; i < peer_count; ++i) peers[i] = lifecycle_pair(broker);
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
