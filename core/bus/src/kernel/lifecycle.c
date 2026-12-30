#include "../bus_internal.h"
#include "../bus_trace_internal.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/un.h>
#include <time.h>
#include <unistd.h>

void xb_lifecycle_cleanup(xbus_broker *b) {
    int i;
    if (atomic_exchange(&b->cleaned, 1)) return; /* 只清理一次 */
    int count;
    xb_conn *list[XB_CONNS_MAX];

    if (b->http_thread_started) {
        pthread_join(b->http_thread, NULL);
        b->http_thread_started = 0;
    }
    {
        int http = atomic_exchange(&b->http_fd, -1);
        if (http >= 0) close(http);
    }
    if (b->udp_thread_started) {
        pthread_join(b->udp_thread, NULL);
        b->udp_thread_started = 0;
    }
    {
        int udp = atomic_exchange(&b->udp_fd, -1);
        if (udp >= 0) close(udp);
    }

    pthread_mutex_lock(&b->lock);
    count = xb_connections_drain(&b->connections, list);
    memset(&b->modules, 0, sizeof(b->modules));
    xb_transactions_shutdown(b);
    for (i = 0; i < count; ++i) xb_hot_unbind(list[i]);
    xb_reactors_destroy(b);
    pthread_mutex_unlock(&b->lock);
    if (b->reject_fd >= 0) close(b->reject_fd);
    for (i = 0; i < count; ++i) xb_conn_free(list[i]);
    int lfd = atomic_exchange(&b->listen_fd, -1);
    if (lfd >= 0) close(lfd);
    if (b->path[0]) unlink(b->path);
}

xbus_broker *xbus_broker_create(void) {
    if (xbus_abi_version() != XBUS_ABI_VERSION) return NULL;
    xbus_broker *b = xb_aligned_zero(sizeof(*b));
    if (!b) return NULL;
    b->reject_fd = -1;
    if (xb_budget_init(&b->out_budget, XB_OUT_GLOBAL_MAX_BYTES)) {
        free(b);
        return NULL;
    }
    if (pthread_mutex_init(&b->access_health_lock, NULL)) {
        xb_budget_destroy(&b->out_budget);
        free(b);
        return NULL;
    }
    if (pthread_mutex_init(&b->lock, NULL)) {
        pthread_mutex_destroy(&b->access_health_lock);
        xb_budget_destroy(&b->out_budget);
        free(b);
        return NULL;
    }
    if (pthread_rwlock_init(&b->access_rw, NULL)) {
        pthread_mutex_destroy(&b->lock);
        pthread_mutex_destroy(&b->access_health_lock);
        xb_budget_destroy(&b->out_budget);
        free(b);
        return NULL;
    }

    atomic_init(&b->running, 0);
    atomic_init(&b->health_mqtt_enabled, 0);
    atomic_init(&b->health_mqtt_connected, 0);
    atomic_init(&b->health_proxy_count, 0);
    atomic_init(&b->health_watch_gaps, 0);
    atomic_init(&b->health_reconciles, 0);
    atomic_init(&b->health_last_reconcile_ok_ms, 0);
    XB_TRACE_INIT(b);
    atomic_init(&b->listen_fd, -1);
    atomic_init(&b->http_fd, -1);
    atomic_init(&b->serve_active, 0);
    atomic_init(&b->cleaned, 0);
    atomic_init(&b->udp_fd, -1);
    atomic_init(&b->access_fn, NULL);
    atomic_init(&b->access_ctx, NULL);
    xb_instance_id(b->route_domain);
    b->hot = xb_hot_create(b);
    for (unsigned i = 0; i < XBUS_BROKER_MAX_REACTORS; ++i) {
        atomic_init(&b->counters[i].requests, 0);
        atomic_init(&b->counters[i].replies, 0);
        atomic_init(&b->counters[i].notifies, 0);
        atomic_init(&b->counters[i].errors, 0);
        atomic_init(&b->counters[i].drops, 0);
        atomic_init(&b->counters[i].notify_drops, 0);
    }
    if (xbus_broker_set_reactors(b, 1) != XBUS_OK) {
        xbus_broker_destroy(b);
        return NULL;
    }
    return b;
}

xbus_code xbus_broker_listen(xbus_broker *b, const char *socket_path) {
    // 监听 Unix 域套接字
    struct sockaddr_un addr;
    int fd;
    if (!b || !socket_path || socket_path[0] == '\0') return XBUS_ERR_INVALID_ARG;
    if (strlen(socket_path) + 1 > sizeof(addr.sun_path)) return XBUS_ERR_INVALID_ARG;
    if (atomic_load(&b->listen_fd) >= 0) return XBUS_ERR_INVALID_STATE; /* 重复 listen */
    /* 一次性生命周期: stop 清理过的 broker 不得再 listen。cleaned 是一次性标志不复位,
     * 若允许二次 serve，会复用已释放的事件资源。重启时应新建 broker。 */
    if (atomic_load(&b->cleaned)) return XBUS_ERR_INVALID_STATE;
    fd = socket(AF_UNIX, SOCK_STREAM, 0);
    if (fd < 0) return XBUS_ERR_UNAVAILABLE;
    memset(&addr, 0, sizeof(addr));
    addr.sun_family = AF_UNIX;
    snprintf(addr.sun_path, sizeof(addr.sun_path), "%s", socket_path);
    {
        struct stat st;
        if (lstat(socket_path, &st) == 0) {
            /* 只清理上次残留的 socket; 普通文件不碰 (防误删) */
            if (!S_ISSOCK(st.st_mode)) {
                close(fd);
                return XBUS_ERR_UNAVAILABLE;
            }
            unlink(socket_path);
        }
    }
    /* 创建时就用 umask 保证 0660, 不依赖事后 chmod: 某些文件系统(如容器 bind mount)
     * 不支持对 socket 做 chmod, 但 umask 在 bind 时生效。 */
    const mode_t old_umask = umask(0117);
    const int bind_rc = bind(fd, (struct sockaddr *)&addr, sizeof(addr));
    umask(old_umask);
    if (bind_rc != 0) {
        close(fd);
        return XBUS_ERR_UNAVAILABLE;
    }
    if (listen(fd, 256) != 0) {
        close(fd);
        unlink(socket_path);
        return XBUS_ERR_UNAVAILABLE;
    }
    xb_set_nosigpipe(fd);
    if (xb_set_nonblock(fd) != 0 || xb_reactor_listen(b, fd) != 0) {
        close(fd);
        unlink(socket_path);
        return XBUS_ERR_UNAVAILABLE;
    }
    /* 本机同组模块可连, 其他用户不可。校验实际模式; 不符则尝试 chmod,
     * 仍不符就 fail closed —— 不能静默保留可能过宽的权限。 */
    {
        struct stat st;
        if (stat(socket_path, &st) != 0) {
            close(fd);
            unlink(socket_path);
            return XBUS_ERR_UNAVAILABLE;
        }
        if ((st.st_mode & 0777) != 0660 && chmod(socket_path, 0660) != 0) {
            close(fd);
            unlink(socket_path);
            return XBUS_ERR_UNAVAILABLE;
        }
    }
    atomic_store(&b->listen_fd, fd);
    snprintf(b->path, sizeof(b->path), "%s", socket_path);
    atomic_store(&b->running, 1);
    return XBUS_OK;
}

/* 公共枚举与内部 xb_transport 必须同值, 否则钩子收到的 transport 是错的 */
_Static_assert(XBUS_ACCESS_UNIX == (int)XB_TRANSPORT_UNIX, "access transport drift");
_Static_assert(XBUS_ACCESS_HTTP == (int)XB_TRANSPORT_HTTP, "access transport drift");
_Static_assert(XBUS_ACCESS_UDP == (int)XB_TRANSPORT_UDP, "access transport drift");

xbus_code xbus_broker_set_access(xbus_broker *b, xbus_access_fn fn, void *ctx) {
    if (!b) return XBUS_ERR_INVALID_ARG;
    pthread_mutex_lock(&b->lock);
    if (fn == NULL) {
        atomic_store(&b->access_fn, NULL);
        atomic_store(&b->access_ctx, NULL);
        xbus_broker_set_access_health(b, 0, 0, 0);
        xbus_broker_set_watch_health(b, 0, 0, 0);
        pthread_mutex_lock(&b->access_health_lock);
        b->http_health = (xb_http_health){0};
        b->access_meters = NULL;
        pthread_mutex_unlock(&b->access_health_lock);
        pthread_mutex_unlock(&b->lock);
        /* 屏障: 先清指针 (新读者不会再调 hook), 再取写锁等在途调用离开。
         * **必须在释放 b->lock 之后取**: hook 内部可能取 b->lock, 反序就是 ABBA。
         * 返回后调用方可以安全销毁 ctx —— 这正是网关 ~state() 需要的保证。 */
        pthread_rwlock_wrlock(&b->access_rw);
        pthread_rwlock_unlock(&b->access_rw);
        return XBUS_OK;
    }
    if (atomic_load(&b->access_fn) != NULL || atomic_load(&b->http_fd) >= 0 ||
        atomic_load(&b->udp_fd) >= 0) {
        pthread_mutex_unlock(&b->lock);
        return XBUS_ERR_INVALID_STATE;
    }
    atomic_store(&b->access_ctx, ctx);
    atomic_store(&b->access_fn, (void *)fn);
    pthread_mutex_unlock(&b->lock);
    return XBUS_OK;
}

void xbus_broker_stop(xbus_broker *b) {
    if (!b) return;
    atomic_store(&b->running, 0);
    /* 不跨线程 shutdown fd: 事件循环定期检查 running, 避免 close 后 fd 被复用的误伤 */
}

int xbus_broker_running(const xbus_broker *b) {
    return b ? atomic_load(&b->running) : 0;
}

void xbus_broker_destroy(xbus_broker *b) {
    struct timespec ts;
    if (!b) return;
    if (atomic_load(&b->running)) xbus_broker_stop(b);
    while (atomic_load(&b->serve_active)) { /* 等 serve 自己清理完 */
        ts.tv_sec = 0;
        ts.tv_nsec = 10 * 1000 * 1000;
        nanosleep(&ts, NULL);
    }
    if (!atomic_load(&b->cleaned)) xb_lifecycle_cleanup(b);
    xb_hot_destroy(b->hot);
    pthread_rwlock_destroy(&b->access_rw);
    pthread_mutex_destroy(&b->access_health_lock);
    xb_budget_destroy(&b->out_budget);
    pthread_mutex_destroy(&b->lock);
    free(b);
}
