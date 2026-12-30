/* 每个连接固定归属一个 Reactor。只有归属线程操作它的 fd、reader 和本地就绪链表。 */
#include "bus_internal.h"

#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>
#ifdef __linux__
#include <sys/epoll.h>
#include <sys/eventfd.h>
#elif defined(__APPLE__)
#include <sys/event.h>
#else
#include <poll.h>
#endif

static _Thread_local xb_reactor *current;
#ifndef NDEBUG
_Thread_local const xbus_broker *xb_registry_guard;
_Thread_local const xb_reactor *xb_shard_guard;
#endif

/* 归属线程只公布访问状态。跨区借槽、同步代投等例外路径由已有的
 * 注册锁串行化，只暂停所需的分片。不能用 xb_executor_index 判断
 * 身份，外部线程的统计也会记到 0 号分片。 */
void xb_route_enter(xb_reactor *r) {
#ifndef NDEBUG
    assert(!xb_registry_guard && !xb_shard_guard);
    xb_shard_guard = r;
#endif
    if (current != r) {
        pthread_mutex_lock(&r->broker->lock);
        xb_access_pause(&r->access);
        return;
    }
    while (!xb_owner_try_enter(&r->access)) {
        /* 已撤回 active，再等维护者释放，避免与暂停发起方相互等待。 */
        pthread_mutex_lock(&r->broker->lock);
        pthread_mutex_unlock(&r->broker->lock);
    }
}

void xb_route_leave(xb_reactor *r) {
#ifndef NDEBUG
    assert(xb_shard_guard == r);
    xb_shard_guard = NULL;
#endif
    if (current == r) {
        xb_owner_leave(&r->access);
    } else {
        xb_access_resume(&r->access);
        pthread_mutex_unlock(&r->broker->lock);
    }
}

unsigned xb_executor_index(const xbus_broker *b) {
    /* 接入线程、停机清理及独立连接没有 Reactor 上下文。 */
    return current && current->broker == b ? current->index : 0;
}

void *xb_aligned_zero(size_t bytes) {
    void *p;
    if (posix_memalign(&p, XB_CACHE_LINE, bytes)) return NULL;
    return memset(p, 0, bytes);
}
enum { XB_IO_ATTACH = 8 };

/* NULL 代表准入事件，Reactor 自身代表跨线程唤醒，其余均为连接。 */
static int add_fd(xb_reactor *r, int fd, void *ptr) {
#ifdef __linux__
    struct epoll_event ev = {.events = EPOLLIN, .data.ptr = ptr};
    return epoll_ctl(r->epfd, EPOLL_CTL_ADD, fd, &ev);
#elif defined(__APPLE__)
    struct kevent ev;
    EV_SET(&ev, fd, EVFILT_READ, EV_ADD, 0, 0, ptr);
    return kevent(r->epfd, &ev, 1, NULL, 0, NULL);
#else
    (void)r;
    (void)fd;
    (void)ptr;
    return 0;
#endif
}

/* 控制面创建独立的双向通知描述符。只把对端随只读映射交给该模块。 */
void xb_ring_open(xb_conn *c) {
#if defined(__linux__) || defined(__APPLE__)
    int pair[2];
    if (socketpair(AF_UNIX, SOCK_DGRAM, 0, pair)) return;
    for (int i = 0; i < 2; ++i) {
        xb_set_nosigpipe(pair[i]);
        if (xb_set_nonblock(pair[i]) || fcntl(pair[i], F_SETFD, FD_CLOEXEC)) goto fail;
    }
    if (add_fd(c->owner, pair[0], c)) goto fail;
    c->ring_plus_one = pair[0] + 1;
    c->pass_plus_one = pair[1] + 1;
    return;
fail:
    close(pair[0]);
    close(pair[1]);
#else
    (void)c;
#endif
}

static void close_ring(xb_conn *c) {
    if (c->ring_plus_one) close(c->ring_plus_one - 1);
    if (c->pass_plus_one) close(c->pass_plus_one - 1);
    c->ring_plus_one = c->pass_plus_one = 0;
}

static void read_ring(xb_conn *c) {
    for (unsigned i = 0; i < XB_RING_CAP; ++i) {
        xb_ring_event ev;
        ssize_t n = recv(c->ring_plus_one - 1, &ev, sizeof ev, MSG_DONTWAIT);
        if (n < 0) break;
        if (n != sizeof ev || (ev.ticket & XB_RING_TAG) != XB_RING_TAG) continue;
        xbus_message m = {.kind = XBUS_REPLY, .req_id = ev.ticket, .error_code = ev.code};
        xb_ring_reply(c, &m, ev.count);
        if (c->heartbeat_interval_ms > 0) atomic_store(&c->last_seen_ms, xb_now_ms());
    }
}

int xb_reactor_listen(xbus_broker *b, int fd) {
    return add_fd(b->reactors, fd, NULL);
}

static void destroy_one(xb_reactor *r) {
    if (r->epfd >= 0) close(r->epfd);
    if (r->wake_read >= 0) close(r->wake_read);
    if (r->wake_write >= 0 && r->wake_write != r->wake_read) close(r->wake_write);
    free(r->results);
}

void xb_reactors_destroy(xbus_broker *b) {
    for (unsigned i = 0; i < b->reactor_count; ++i) destroy_one(&b->reactors[i]);
    free(b->reactors);
    b->reactors = NULL;
    b->reactor_count = 0;
}

static int init_one(xb_reactor *r, xbus_broker *b, unsigned count) {
    r->broker = b;
    r->epfd = r->wake_read = r->wake_write = -1;
    for (unsigned i = 0; i < count; ++i) atomic_init(&r->inbox[i].head, 0);
    xb_access_init(&r->access);
#ifdef __linux__
    r->epfd = epoll_create1(EPOLL_CLOEXEC);
    if (r->epfd < 0) goto fail;
#elif defined(__APPLE__)
    r->epfd = kqueue();
    if (r->epfd < 0 || fcntl(r->epfd, F_SETFD, FD_CLOEXEC) < 0) goto fail;
#endif
    /* 单 Reactor 也接收 SDK 的共享环通知。 */
#ifdef __linux__
    r->wake_write = r->wake_read = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    if (r->wake_read < 0 || add_fd(r, r->wake_read, r)) goto fail;
#else
    int fds[2];
    if (pipe(fds)) goto fail;
    r->wake_read = fds[0];
    r->wake_write = fds[1];
    for (int i = 0; i < 2; ++i) {
        if (xb_set_nonblock(fds[i]) || fcntl(fds[i], F_SETFD, FD_CLOEXEC) < 0) goto fail;
    }
    if (add_fd(r, r->wake_read, r)) goto fail;
#endif
    return 0;
fail:
    destroy_one(r);
    return -1;
}

xbus_code xbus_broker_set_reactors(xbus_broker *b, unsigned count) {
    if (!b || !count || count > XBUS_BROKER_MAX_REACTORS || count > XB_PENDING_CAP)
        return XBUS_ERR_INVALID_ARG;
    if (atomic_load(&b->serve_active) || atomic_load(&b->cleaned) || atomic_load(&b->running) ||
        atomic_load(&b->listen_fd) >= 0 || b->connections.count) return XBUS_ERR_INVALID_STATE;
    if (count == b->reactor_count) return XBUS_OK;
    for (unsigned i = 0; i < XB_MODULES_MAX; ++i)
        if (b->policies[i].policy.reactor_plus_one > count) return XBUS_ERR_INVALID_ARG;
    xb_reactor *pool = xb_aligned_zero(count * sizeof(*pool));
    if (!pool) return XBUS_ERR_INTERNAL;
    for (unsigned i = 0; i < count; ++i) {
        if (init_one(&pool[i], b, count)) {
            while (i) destroy_one(&pool[--i]);
            free(pool);
            return XBUS_ERR_UNAVAILABLE;
        }
        size_t first = (size_t)i * XB_PENDING_CAP / count;
        pool[i].pending = b->pending + first;
        size_t capacity = (size_t)(i + 1) * XB_PENDING_CAP / count - first;
        pool[i].index = i;
        xb_pending_init(&pool[i], (unsigned)capacity);
        atomic_init(&pool[i].result_sources, 0);
        if (count > 1) {
            pool[i].results = xb_aligned_zero(count * sizeof(xb_completion_ring));
            if (!pool[i].results) {
                for (unsigned j = 0; j <= i; ++j) destroy_one(&pool[j]);
                free(pool);
                return XBUS_ERR_INTERNAL;
            }
            for (unsigned j = 0; j < count; ++j) xb_spsc_init(&pool[i].results[j].cursor);
        }
    }
    xb_reactors_destroy(b);
    b->reactors = pool;
    b->reactor_count = count;
    xb_budget_repartition(&b->out_budget, count);
    return XBUS_OK;
}

static int update_interest(xb_conn *c) {
#ifdef __linux__
    struct epoll_event ev = {.data.ptr = c};
    if (!c->drain_until) ev.events |= EPOLLIN;
    if (c->write_blocked) ev.events |= EPOLLOUT;
    return epoll_ctl(c->owner->epfd, EPOLL_CTL_MOD, c->fd, &ev);
#elif defined(__APPLE__)
    struct kevent ev[2];
    EV_SET(&ev[0], c->fd, EVFILT_READ, c->drain_until ? EV_DISABLE : EV_ENABLE, 0, 0, c);
    EV_SET(&ev[1], c->fd, EVFILT_WRITE, EV_ADD | (c->write_blocked ? EV_ENABLE : EV_DISABLE),
           0, 0, c);
    return kevent(c->owner->epfd, ev, 2, NULL, 0, NULL);
#else
    (void)c;
    return 0;
#endif
}

static void schedule_local(xb_conn *c, unsigned events) {
    xb_ready_add(&c->owner->ready, c, events);
}

static void signal_wake(xb_reactor *r) {
    uint64_t one = 1;
    ssize_t n;
    do { n = write(r->wake_write, &one, sizeof(one)); } while (n < 0 && errno == EINTR);
    /* EAGAIN 表示已有未消费的唤醒。 */
    if (n < 0 && errno != EAGAIN && errno != EWOULDBLOCK)
        atomic_store(&r->broker->running, 0);
}

/* 消息已经按序进入目标的有界出站队列。跨线程只交接连接指针和事件位，
 * 每连接最多进入收件箱一次，节点由连接持有，无需分配或等待空槽。 */
void xb_reactor_schedule(xb_conn *c, unsigned events) {
    xb_reactor *r = c->owner;
    if (r == current || r->wake_write < 0) {
        schedule_local(c, events);
        return;
    }
    const int internal = current && current->broker == r->broker;
    const unsigned source = internal ? current->index : r->index;
    int wake = xb_inbox_post(&r->inbox[source], c, events);
    /* serve 前装配的连接在首次 wait 前统一取走，无需唤醒。 */
    if (!wake) return;
    if (internal)
        current->wake_mask |= 1u << r->index;
    else
        signal_wake(r);
}

static void flush_wakes(xb_reactor *r) {
    unsigned mask = r->wake_mask;
    r->wake_mask = 0;
    for (unsigned i = 0; mask; ++i, mask >>= 1) {
        if (!(mask & 1u)) continue;
        signal_wake(&r->broker->reactors[i]);
    }
}

static void read_wake(xb_reactor *r) {
    uint64_t value;
    while (read(r->wake_read, &value, sizeof(value)) < 0 && errno == EINTR) {}
}

void xb_conn_free(xb_conn *c) {
    xb_hot_unbind(c);
    xb_hot_free_inbox(c);
    close_ring(c);
    if (c->shared_fd >= 0 && c->shared) close(c->shared_fd);
    xb_shm_free(c->shared);
    if (c->return_plus_one) close(c->return_plus_one - 1);
    if (c->reader && c->reader->received_plus_one) close(c->reader->received_plus_one - 1);
    if (c->fd >= 0) close(c->fd);
    xb_conn_discard(c);
    xb_out_pool_clear(c);
    pthread_mutex_destroy(&c->qlock);
    free(c->async_routes);
    free(c->reader);
    free(c->contract_json);
    free(c);
}

/* 槽满时暂缓 accept，改为等待一条待拒绝连接的握手。原有 20ms 时间窗
 * 只限制该连接，其他客户端仍能继续收发。先读掉握手以免 close 触发 RST。 */
static void reject_step(xbus_broker *b) {
    char sink[2048], line[80];
    int fd = b->reject_fd;
    for (size_t i = 0; i <= XBUS_MAX_MESSAGE / sizeof(sink); ++i) {
        ssize_t n = recv(fd, sink, sizeof(sink), MSG_DONTWAIT);
        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR) &&
            xb_now_ms() < b->reject_until) return;
        if (n <= 0 || memchr(sink, '\n', (size_t)n)) break;
    }
    int n = snprintf(line, sizeof(line), "{\"xbus\":%u,\"ok\":false,\"code\":%d}\n",
                     XBUS_PROTOCOL_VERSION, XBUS_ERR_UNAVAILABLE);
    int flags = MSG_DONTWAIT;
#ifdef MSG_NOSIGNAL
    flags |= MSG_NOSIGNAL;
#endif
    if (n > 0 && (size_t)n < sizeof(line)) (void)send(fd, line, (size_t)n, flags);
    close(fd);
    b->reject_fd = -1;
    int lfd = atomic_load(&b->listen_fd);
    if (lfd >= 0 && xb_reactor_listen(b, lfd) != 0) atomic_store(&b->running, 0);
}

static void reject_full(xbus_broker *b, int fd) {
#ifdef __linux__
    int lfd = atomic_load(&b->listen_fd);
    if (lfd >= 0 && epoll_ctl(b->reactors->epfd, EPOLL_CTL_DEL, lfd, NULL) != 0) {
        close(fd);
        return;
    }
#elif defined(__APPLE__)
    int lfd = atomic_load(&b->listen_fd);
    struct kevent ev;
    EV_SET(&ev, lfd, EVFILT_READ, EV_DELETE, 0, 0, NULL);
    if (lfd >= 0 && kevent(b->reactors->epfd, &ev, 1, NULL, 0, NULL) < 0) {
        close(fd);
        return;
    }
#endif
    b->reject_fd = fd;
    b->reject_until = xb_now_ms() + 20;
    if (xb_reactor_listen(b, fd) != 0) b->reject_until = 0;
    reject_step(b);
}

static int attach(xb_conn *c) {
    xb_reactor *r = c->owner;
    c->local_slot = r->live_count;
    r->live[r->live_count++] = c;
    return add_fd(r, c->fd, c);
}

void xb_broker_add_conn(xbus_broker *b, int fd, xb_transport tr) {
    xb_set_nosigpipe(fd);
    if (xb_set_nonblock(fd) != 0) {
        close(fd);
        return;
    }
    /* 只有接入线程增加连接，其他线程在释放槽位时只会降低计数。 */
    pthread_mutex_lock(&b->lock);
    int full = xb_connections_full(&b->connections);
    pthread_mutex_unlock(&b->lock);
    if (full) {
        reject_full(b, fd);
        return;
    }
    xb_conn *c = xb_aligned_zero(sizeof(*c));
    if (!c || pthread_mutex_init(&c->qlock, NULL) != 0) {
        free(c);
        close(fd);
        return;
    }
    c->fd = fd;
    c->broker = b;
    c->shared_fd = c->hot_slot = -1;
    c->refs = 2;
    c->transport = tr;
    atomic_init(&c->stream_gid, 0);
    atomic_init(&c->inbox_events, 0);
    c->feat = XBUS_FEAT_MASK;
    c->open_until = xb_now_ms() + XB_OPEN_TIMEOUT_MS;
    c->reader = calloc(1, sizeof(*c->reader));
    if (!c->reader) {
        xb_conn_free(c);
        return;
    }
    c->reader->fd = fd;
    atomic_init(&c->pending_used, 0);
    atomic_init(&c->streams_used, 0);
    pthread_mutex_lock(&b->lock);
    c->owner = xb_select_reactor_locked(b);
    xb_connections_add(&b->connections, c);
    pthread_mutex_unlock(&b->lock);
    /* serve 前可直接装配测试连接。运行中交给 owner 注册 fd。 */
    if (atomic_load(&b->serve_active) && current != c->owner) xb_reactor_schedule(c, XB_IO_ATTACH);
    else if (attach(c)) schedule_local(c, XB_IO_ABORT);
}

static int wait_ready(xb_reactor *r, int timeout) {
    xbus_broker *b = r->broker;
    int accept_ready = 0;
#ifdef __linux__
    struct epoll_event ev[64];
    int n = epoll_wait(r->epfd, ev, 64, timeout);
    if (n < 0) return errno == EINTR ? 0 : -1;
    for (int i = 0; i < n; ++i) {
        if (ev[i].data.ptr == r) {
            read_wake(r);
            continue;
        }
        xb_conn *c = ev[i].data.ptr;
        uint32_t flags = ev[i].events;
        if (!c) {
            if (b->reject_fd < 0 && (flags & (EPOLLHUP | EPOLLERR))) return -1;
            accept_ready = 1;
            continue;
        }
        if (flags & (EPOLLIN | EPOLLHUP | EPOLLERR)) schedule_local(c, XB_IO_READ);
        if (flags & (EPOLLOUT | EPOLLHUP | EPOLLERR)) schedule_local(c, XB_IO_WRITE);
    }
#elif defined(__APPLE__)
    struct kevent ev[64];
    struct timespec ts = {.tv_sec = timeout / 1000, .tv_nsec = (timeout % 1000) * 1000000L};
    int n = kevent(r->epfd, NULL, 0, ev, 64, &ts);
    if (n < 0) return errno == EINTR ? 0 : -1;
    for (int i = 0; i < n; ++i) {
        if (ev[i].udata == r) {
            read_wake(r);
        } else if (!ev[i].udata) {
            if (b->reject_fd < 0 && (ev[i].flags & (EV_ERROR | EV_EOF))) return -1;
            accept_ready = 1;
        } else {
            xb_conn *c = ev[i].udata;
            schedule_local(c, ev[i].filter == EVFILT_READ ? XB_IO_READ : XB_IO_WRITE);
        }
    }
#else
    struct pollfd fds[XB_CONNS_MAX + 2];
    int count = 0;
    int primary = r == b->reactors;
    if (primary) {
        int source = b->reject_fd >= 0 ? b->reject_fd : atomic_load(&b->listen_fd);
        fds[count++] = (struct pollfd){.fd = source, .events = POLLIN};
    }
    if (r->wake_read >= 0)
        fds[count++] = (struct pollfd){.fd = r->wake_read, .events = POLLIN};
    for (int i = 0; i < r->live_count; ++i) {
        xb_conn *c = r->live[i];
        fds[i + count] = (struct pollfd){.fd = c->fd,
            .events = (c->drain_until ? 0 : POLLIN) | (c->write_blocked ? POLLOUT : 0)};
    }
    int n = poll(fds, r->live_count + count, timeout);
    if (n < 0) return errno == EINTR ? 0 : -1;
    if (primary) {
        if (b->reject_fd < 0 && (fds[0].revents & (POLLERR | POLLHUP | POLLNVAL))) return -1;
        accept_ready = fds[0].revents != 0;
    }
    if (r->wake_read >= 0 && fds[count - 1].revents) read_wake(r);
    for (int i = 0; i < r->live_count; ++i) {
        short flags = fds[i + count].revents;
        xb_conn *c = r->live[i];
        if (flags & (POLLIN | POLLHUP | POLLERR | POLLNVAL)) schedule_local(c, XB_IO_READ);
        if (flags & (POLLOUT | POLLHUP | POLLERR | POLLNVAL)) schedule_local(c, XB_IO_WRITE);
    }
#endif
    return accept_ready;
}

/* finish 释放事件循环引用后，若仍有外部引用，留到下一轮超时检查再回收。 */
static int reap_locked(xbus_broker *b, xb_conn *c) {
    if (c->refs != 1) return 0;
    xb_reactor *r = c->owner;
    xb_conn *local = r->live[--r->live_count];
    r->live[c->local_slot] = local;
    local->local_slot = c->local_slot;
    r->live[r->live_count] = NULL;
    xb_connections_remove(&b->connections, c);
    return 1;
}

static void finish(xb_conn *c) {
    xbus_broker *b = c->broker;
    if (!c->drain_until) xb_conn_cleanup(b, c);
    /* 摘掉路由、watch 和 pending 后已无新生产者。 */
    for (unsigned i = 0; i < b->reactor_count; ++i)
        xb_inbox_cancel(&c->owner->inbox[i], &c->owner->ready, c);
    close_ring(c);
#ifdef __linux__
    (void)epoll_ctl(c->owner->epfd, EPOLL_CTL_DEL, c->fd, NULL);
#endif
    close(c->fd);
    c->fd = -1;
    xb_conn_discard(c);
    pthread_mutex_lock(&b->lock);
    c->refs--;
    int reaped = reap_locked(b, c);
    pthread_mutex_unlock(&b->lock);
    if (reaped) xb_conn_free(c);
}

static void process_ready(xb_conn *c) {
    unsigned again = 0;
    int was_blocked = c->write_blocked;
    int was_draining = c->drain_until != 0;
    if ((c->events & XB_IO_ATTACH) && attach(c)) goto close_now;
    if (c->events & XB_IO_ABORT) goto close_now;
    if ((c->events & XB_IO_READ) && !was_draining) {
        if (c->ring_plus_one) read_ring(c);
        int more = xb_conn_read_ready(c);
        if (more < 0) {
            /* 先摘路由，再给已入队的错误回复最多 200ms。期间不再处理输入。 */
            xb_conn_cleanup(c->broker, c);
            c->drain_until = xb_now_ms() + 200;
            pthread_mutex_lock(&c->qlock);
            c->closing = 1;
            pthread_mutex_unlock(&c->qlock);
        } else if (more) again |= XB_IO_READ;
    }
    if (c->events & XB_IO_ABORT) goto close_now;
    if (c->events & XB_IO_WRITE) {
        xb_flush_result rc = xb_conn_flush(c);
        if (rc == XB_FLUSH_ERROR) goto close_now;
        c->write_blocked = rc == XB_FLUSH_BLOCKED;
        if (rc == XB_FLUSH_YIELD) again |= XB_IO_WRITE;
    }
    if (c->drain_until && !c->qhead) goto close_now;
    if ((was_blocked != c->write_blocked || was_draining != !!c->drain_until) &&
        update_interest(c) != 0) goto close_now;
    c->events = 0;
    if (again) xb_reactor_schedule(c, again);
    return;
close_now:
    finish(c);
}

static void check_timeouts(xb_reactor *r, long long now) {
    xbus_broker *b = r->broker;
    for (int i = 0; i < r->live_count; ++i) {
        xb_conn *c = r->live[i];
        if (c->fd < 0) {
            pthread_mutex_lock(&b->lock);
            int reaped = reap_locked(b, c);
            pthread_mutex_unlock(&b->lock);
            if (reaped) {
                xb_conn_free(c);
                --i; /* 检查补位的连接 */
            }
            continue;
        }
        if ((c->write_until && now >= c->write_until) ||
            (c->drain_until && now >= c->drain_until)) {
            xb_reactor_schedule(c, XB_IO_ABORT);
        } else if (!c->drain_until &&
                   ((!c->opened && now >= c->open_until) ||
                    (c->reader->frame_ts && now - c->reader->frame_ts >= XB_FRAME_DEADLINE_MS))) {
            /* 复用 reader 的完整帧优先与半帧判错逻辑。 */
            xb_reactor_schedule(c, XB_IO_READ);
        }
    }
}

static void collect_inboxes(xb_reactor *r, int may_sleep) {
    if (r->wake_read < 0) return;
    for (unsigned i = 0; i < r->broker->reactor_count; ++i)
        xb_inbox_collect(&r->inbox[i], &r->ready, may_sleep);
}

/* Reactor 0 兼任接入线程，统一负责满载拒绝、租约和定期清理。
 * 其余线程仅处理所属连接，停机时至多等待一个 50ms 检查周期。 */
static void *run_loop(void *arg) {
    xb_reactor *r = arg;
    xbus_broker *b = r->broker;
    int primary = r == b->reactors;
    current = r;
    long long next_check = xb_now_ms(), next_maintenance = next_check + 1000;
    int expiring = 0;
    while (atomic_load(&b->running)) {
        long long now = xb_now_ms();
        if (atomic_load_explicit(&r->result_sources, memory_order_acquire)) {
            xb_route_enter(r);
            xb_drain_completions(r);
            xb_route_leave(r);
        }
        if (expiring || now >= next_check) {
            xb_route_enter(r);
            expiring = xb_pending_expire_batch(r, now, 256);
            xb_route_leave(r);
        }
        if (now >= next_check) {
            check_timeouts(r, now);
            next_check = now + 50;
        }
        if (primary && now >= next_maintenance) {
            xb_broker_maintain(b, now);
            next_maintenance = now + 1000;
        }
        long long until = expiring ? now : next_check;
        if (primary && b->reject_fd >= 0 && b->reject_until < until) until = b->reject_until;
        if (r->wake_mask) flush_wakes(r);
        collect_inboxes(r, now < until);
        int timeout = r->ready.head || atomic_load(&r->result_sources) || now >= until ? 0 : (int)(until - now);
        int ready = wait_ready(r, timeout);
        if (timeout) collect_inboxes(r, 0);
        if (ready < 0) break;
        /* 大量粘包可在用户态反复排队。限制连续处理时间，及时接收新事件。 */
        long long slice_end = xb_now_ms() + 2;
        for (int i = 0; i < 64 && r->ready.head && atomic_load(&b->running); ++i) {
            xb_conn *c = xb_ready_take(&r->ready);
            process_ready(c);
            if (r->wake_mask) flush_wakes(r);
            if (xb_now_ms() >= slice_end) break;
        }
        if (!primary) continue;
        if (b->reject_fd >= 0) {
            if (ready || xb_now_ms() >= b->reject_until) reject_step(b);
        } else if (ready) {
            for (int i = 0; i < 32 && atomic_load(&b->running); ++i) {
                int fd = accept(atomic_load(&b->listen_fd), NULL, NULL);
                if (fd < 0) break;
                xb_broker_add_conn(b, fd, XB_TRANSPORT_UNIX);
                if (b->reject_fd >= 0) break;
            }
        }
    }
    atomic_store(&b->running, 0);
    current = NULL;
    return NULL;
}

void xb_reactor_run(xbus_broker *b) {
    unsigned started = 1;
    while (started < b->reactor_count && atomic_load(&b->running)) {
        xb_reactor *r = &b->reactors[started];
        if (pthread_create(&r->thread, NULL, run_loop, r)) {
            atomic_store(&b->running, 0);
            break;
        }
        ++started;
    }
    if (atomic_load(&b->running)) run_loop(b->reactors);
    /* 即使部分启动失败，也必须等所有生产者退出才能释放连接和唤醒 fd。 */
    for (unsigned i = 1; i < started; ++i) pthread_join(b->reactors[i].thread, NULL);
}
