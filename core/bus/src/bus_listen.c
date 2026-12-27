#include "bus_internal.h"

#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

static int parse_host_port(const char *text, struct sockaddr_in *addr);

/* ----------- HTTP/UDP 接入: broker 只 accept/recvfrom, 协议解析全归注册的钩子 -----------
 * 这里曾经有一份完整的 C 版信封实现 (find_ci / http_read_body / access_http_status /
 * access_reply_json / bus_exchange), 与 C++ 网关的 gateway::exchange 是同一职责的两份代码。
 * 而它存在的理由 —— "HTTP 与 UDP 的 JSON 信封一致, 写一份共用函数给两个 accept 循环调" ——
 * 网关已经原样满足了 (gateway::exchange 同时服务 handle_http 与 hook 的 UDP 分支)。
 * 留着的代价是协议特性只进了一半: HTTPS / timeout_ms 预算 / 锚定 header 解析 /
 * 超大 body 回 413 都只加进 C++ 那份, C 这份静悄悄地缺, 且每个后续信封改动都要做两遍。
 * 现在 listen_http/listen_udp 要求先注册钩子,
 * "传输开着但没有协议层"这个状态在 API 层就不可能存在。 */

/* 接入层已注销 (gateway::stop()) 或注册方拒绝接管时的错误信封。返回写入长度。
 * code 用 CLOSED 而不是 UNAVAILABLE: 网关队列满时回的是 UNAVAILABLE ("忙, 可重试"),
 * 这里是"接入层没了, 重试也没用" —— 两者都是 HTTP 503, 客户端必须能靠 code 区分。
 * reason 用 ASCII 固定串, 免得 Content-Length 与多字节字符的字节数混淆;
 * code 由枚举生成而不是手写常量, 避免与 bus.h 漂移。 */
static int access_detached_envelope(char *buf, size_t cap) {
    return snprintf(buf, cap,
                    "{\"status\":false,\"code\":%d,\"data\":{\"reason\":\"access layer detached\"}}",
                    (int)XBUS_ERR_CLOSED);
}

/* 小固定响应 (detached 503) 也走完整写: 单次 send 零窗口下可能短写,
 * 与网关 send_all 修复同类。新连接 + 小载荷几乎必然一次装进发送缓冲, 循环是防御性一致;
 * fd 阻塞且无 SO_SNDTIMEO, 但缓冲有空位时 send 立即返回, 不会钉住 accept 线程。 */
static void send_all_small(int fd, const char *buf, size_t len) {
#ifdef MSG_NOSIGNAL
    const int flags = MSG_NOSIGNAL;
#else
    const int flags = 0;
#endif
    size_t off = 0;
    while (off < len) {
        ssize_t n = send(fd, buf + off, len - off, flags);
        if (n <= 0) return;
        off += (size_t)n;
    }
}

static void http_send_detached(int fd) {
    char body[160];
    char hdr[192];
    const int bn = access_detached_envelope(body, sizeof(body));
    int hn;
    if (bn <= 0 || (size_t)bn >= sizeof(body)) return; /* 截断了就别发半截 JSON */
    hn = snprintf(hdr, sizeof(hdr),
                  "HTTP/1.1 503 Service Unavailable\r\n"
                  "Content-Type: application/json\r\nConnection: close\r\n"
                  "Content-Length: %d\r\n\r\n", bn);
    if (hn > 0 && (size_t)hn < sizeof(hdr)) send_all_small(fd, hdr, (size_t)hn);
    send_all_small(fd, body, (size_t)bn);
    /* 半关写方向后**有界排空**读方向再让调用方 close: 这条路径根本没读请求体, 而
     * close() 时接收缓冲区还有未读数据会让内核发 RST, 把尚未送达的响应体一起丢掉
     * (实测客户端只收到 header, body 全失)。SO_RCVTIMEO=2s 兜住不发的对端,
     * 总量上限兜住一直灌的对端。 */
    shutdown(fd, SHUT_WR);
    {
        char drain[1024];
        size_t total = 0;
        while (total < 128 * 1024) {
            const ssize_t r = recv(fd, drain, sizeof(drain), 0);
            if (r <= 0) break;
            total += (size_t)r;
        }
    }
}

static void *http_accept_main(void *arg) {
    xbus_broker *b = (xbus_broker *)arg;
    while (atomic_load(&b->running)) {
        struct pollfd pfd;
        int pr;
        pfd.fd = atomic_load(&b->http_fd);
        pfd.events = POLLIN;
        pfd.revents = 0;
        pr = poll(&pfd, 1, 100);
        if (!atomic_load(&b->running)) break;
        if (pr <= 0 || !(pfd.revents & POLLIN)) continue;
        for (;;) {
            int cfd;
            if (!atomic_load(&b->running)) break;
            cfd = accept(atomic_load(&b->http_fd), NULL, NULL);
            struct timeval tv;
            xbus_access_request areq;
            xbus_access_reply arep;
            xbus_access_fn afn;
            void *actx;
            int taken = 0;
            if (cfd < 0) break;
            xb_set_nosigpipe(cfd);
            fcntl(cfd, F_SETFL, fcntl(cfd, F_GETFL, 0) & ~O_NONBLOCK); /* accepted 继承非阻塞 */
            tv.tv_sec = 2;
            tv.tv_usec = 0;
            setsockopt(cfd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
            /* 接入钩子: 接管后 fd 归注册方 (C++ 接入层), 本循环不再 close 它, 也不做任何
             * framing / 信封解析。注册方应尽快返回 (把 fd 丢给自己的 worker 池), accept 循环
             * 才不会被慢请求堵住。fn/ctx 各只原子读一次且要求都非空: 注销
             * set_access(b,NULL,NULL) 可能与此并发。
             * listen_http 已要求先注册钩子, 所以"没有钩子"只可能是注销之后 -> 回 503。
             * (顺带去掉原先这条线程栈上 70KB 的 body 缓冲: 读 body 已经是注册方的事了。) */
            /* 读锁覆盖"读指针 + 调用"整段: 注销侧的写锁据此排空在途调用。 */
            pthread_rwlock_rdlock(&b->access_rw);
            afn = (xbus_access_fn)atomic_load(&b->access_fn);
            actx = atomic_load(&b->access_ctx);
            if (afn != NULL && actx != NULL) {
                memset(&areq, 0, sizeof(areq));
                memset(&arep, 0, sizeof(arep));
                areq.transport = XBUS_ACCESS_HTTP;
                areq.fd = cfd;
                taken = (afn(actx, &areq, &arep) == 0);
            }
            pthread_rwlock_unlock(&b->access_rw);
            if (taken) continue; /* fd 已归注册方, 不能 close */
            http_send_detached(cfd);
            close(cfd);
        }
    }
    return NULL;
}

xbus_code xbus_broker_listen_http(xbus_broker *b, const char *bind_addr) {
    struct sockaddr_in addr;
    if (b && atomic_load(&b->http_fd) >= 0) return XBUS_ERR_INVALID_STATE;
    if (b && atomic_load(&b->cleaned)) return XBUS_ERR_INVALID_STATE; /* 一次性, 同 listen */
    if (b && b->path[0] == '\0') return XBUS_ERR_INVALID_STATE;
    struct sockaddr_in local;
    socklen_t len = sizeof(local);
    int fd;
    int one = 1;
    if (!b || !bind_addr || parse_host_port(bind_addr, &addr) != 0) {
        return XBUS_ERR_INVALID_ARG;
    }
    /* 接入协议层是必需的: 信封解析 / HTTPS / timeout 预算只存在于注册的钩子里, broker 自己
     * 不再内置第二份实现。允许"没钩子也能 listen"就等于允许"传输开着但没有协议层"。 */
    if (atomic_load(&b->access_fn) == NULL || atomic_load(&b->access_ctx) == NULL) {
        return XBUS_ERR_INVALID_STATE;
    }
    fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return XBUS_ERR_UNAVAILABLE;
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
    if (bind(fd, (const struct sockaddr *)&addr, sizeof(addr)) != 0 ||
        listen(fd, 32) != 0 || getsockname(fd, (struct sockaddr *)&local, &len) != 0) {
        close(fd);
        return XBUS_ERR_UNAVAILABLE;
    }
    fcntl(fd, F_SETFL, fcntl(fd, F_GETFL, 0) | O_NONBLOCK);
    xb_set_nosigpipe(fd);
    /* 与 set_access 共用锁: 钩子校验和 fd 发布之间不得插入注销, 否则会留下
     * 已开始 listen、但协议层已为 NULL 的接入层。 */
    pthread_mutex_lock(&b->lock);
    if (atomic_load(&b->access_fn) == NULL || atomic_load(&b->access_ctx) == NULL ||
        atomic_load(&b->http_fd) >= 0) {
        pthread_mutex_unlock(&b->lock);
        close(fd);
        return XBUS_ERR_INVALID_STATE;
    }
    atomic_store(&b->http_fd, fd);
    b->http_port = ntohs(local.sin_port);
    pthread_mutex_unlock(&b->lock);
    if (pthread_create(&b->http_thread, NULL, http_accept_main, b) != 0) {
        close(fd);
        atomic_store(&b->http_fd, -1);
        return XBUS_ERR_INTERNAL;
    }
    b->http_thread_started = 1;
    return XBUS_OK;
}

/* ---------------- UDP 接入协议 (不是模块; 一次性, 支持广播收发) ---------------- */

/* UDP 回包统一走这里。sendto 的返回值以前被丢掉: 回包超过数据报上限 (EMSGSIZE)
 * 或分片丢失时调用方只能干等收包窗口超时。现在超限时补一个装得下的错误信封。 */
static void udp_send_reply(xbus_broker *b, const char *data, size_t len,
                           const struct sockaddr *peer, socklen_t peer_len) {
    ssize_t sent;
    if (data == NULL || len == 0) return;
    sent = sendto(atomic_load(&b->udp_fd), data, len, 0, peer, peer_len);
    if (sent >= 0 || errno != EMSGSIZE) return;
    /* 回包超过数据报上限: 补一个装得下的错误信封 (code -6 = XBUS_ERR_TOO_LARGE)。
     * 固定字面量, 必然装得下; 不再走已删除的 access_reply_json。 */
    {
        static const char kTooLarge[] =
            "{\"status\":false,\"code\":-6,\"data\":{\"reason\":\"reply too large\"}}";
        (void)sendto(atomic_load(&b->udp_fd), kTooLarge, sizeof(kTooLarge) - 1, 0, peer, peer_len);
    }
}

static void *udp_accept_main(void *arg) {
    xbus_broker *b = (xbus_broker *)arg;
    char buf[65536];
    while (atomic_load(&b->running)) {
        struct pollfd pfd;
        struct sockaddr_in from;
        socklen_t fromlen = sizeof(from);
        int pr;
        ssize_t n;
        pfd.fd = atomic_load(&b->udp_fd);
        pfd.events = POLLIN;
        pfd.revents = 0;
        pr = poll(&pfd, 1, 100);
        if (!atomic_load(&b->running)) break;
        if (pr <= 0 || !(pfd.revents & POLLIN)) continue;
        n = recvfrom(atomic_load(&b->udp_fd), buf, sizeof(buf) - 1, 0,
                     (struct sockaddr *)&from, &fromlen);
        if (n <= 0) continue;
        buf[n] = '\0';
        /* 接入钩子: 数据报字节 + peer 交给注册方, 回复由 broker sendto。
         * fn/ctx 各只原子读一次且要求都非空: 注销 set_access(b,NULL,NULL) 可能与本循环并发。 */
        xbus_access_request areq;
        xbus_access_reply arep;
        int udp_taken = 0;
        memset(&areq, 0, sizeof(areq));
        memset(&arep, 0, sizeof(arep));
        /* 读锁只覆盖"读指针 + 调用", 回复发送放到锁外: 分支里有 continue,
         * 把解锁留在分支内会漏解锁并死锁。 */
        pthread_rwlock_rdlock(&b->access_rw);
        {
            xbus_access_fn afn = (xbus_access_fn)atomic_load(&b->access_fn);
            void *actx = atomic_load(&b->access_ctx);
            if (afn != NULL && actx != NULL) {
                areq.transport = XBUS_ACCESS_UDP;
                areq.fd = -1;
                areq.peer = (const struct sockaddr *)&from;
                areq.peer_len = (size_t)fromlen;
                areq.data = buf;
                areq.data_len = (size_t)n;
                udp_taken = (afn(actx, &areq, &arep) == 0);
            }
        }
        pthread_rwlock_unlock(&b->access_rw);
        if (udp_taken) {
            udp_send_reply(b, arep.data, arep.data_len, (struct sockaddr *)&from, fromlen);
            free(arep.data);
            continue;
        }
        free(arep.data); /* 拒绝处理却填了回复: 丢掉, 别泄漏 */
        /* 没有钩子接管。listen_udp 已要求先注册钩子, 所以走到这里只可能是注销之后:
         * 回一个明确的错误信封 (与 HTTP 503 同源、同 code), 不退回任何内置实现。 */
        {
            char detached[160];
            const int dn = access_detached_envelope(detached, sizeof(detached));
            if (dn > 0 && (size_t)dn < sizeof(detached)) {
                udp_send_reply(b, detached, (size_t)dn,
                               (const struct sockaddr *)&from, fromlen);
            }
        }
    }
    return NULL;
}

xbus_code xbus_broker_listen_udp(xbus_broker *b, const char *bind_addr) {
    struct sockaddr_in addr;
    if (b && atomic_load(&b->udp_fd) >= 0) return XBUS_ERR_INVALID_STATE;
    if (b && atomic_load(&b->cleaned)) return XBUS_ERR_INVALID_STATE; /* 一次性, 同 listen */
    if (b && b->path[0] == '\0') return XBUS_ERR_INVALID_STATE;
    struct sockaddr_in local;
    socklen_t len = sizeof(local);
    int fd;
    int one = 1;
    if (!b || !bind_addr || parse_host_port(bind_addr, &addr) != 0) {
        return XBUS_ERR_INVALID_ARG;
    }
    /* 同 listen_http: UDP 与 HTTP 共用同一层信封协议, 没注册钩子就不许开 */
    if (atomic_load(&b->access_fn) == NULL || atomic_load(&b->access_ctx) == NULL) {
        return XBUS_ERR_INVALID_STATE;
    }
    fd = socket(AF_INET, SOCK_DGRAM, 0);
    if (fd < 0) return XBUS_ERR_UNAVAILABLE;
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
    setsockopt(fd, SOL_SOCKET, SO_BROADCAST, &one, sizeof(one));
    if (bind(fd, (const struct sockaddr *)&addr, sizeof(addr)) != 0 ||
        getsockname(fd, (struct sockaddr *)&local, &len) != 0) {
        close(fd);
        return XBUS_ERR_UNAVAILABLE;
    }
    xb_set_nosigpipe(fd);
    pthread_mutex_lock(&b->lock);
    if (atomic_load(&b->access_fn) == NULL || atomic_load(&b->access_ctx) == NULL ||
        atomic_load(&b->udp_fd) >= 0) {
        pthread_mutex_unlock(&b->lock);
        close(fd);
        return XBUS_ERR_INVALID_STATE;
    }
    atomic_store(&b->udp_fd, fd);
    b->udp_port = ntohs(local.sin_port);
    pthread_mutex_unlock(&b->lock);
    if (pthread_create(&b->udp_thread, NULL, udp_accept_main, b) != 0) {
        close(fd);
        atomic_store(&b->udp_fd, -1);
        return XBUS_ERR_INTERNAL;
    }
    b->udp_thread_started = 1;
    return XBUS_OK;
}


/* ---------------- TCP 接入协议 (不是模块) ---------------- */

static int parse_host_port(const char *text, struct sockaddr_in *addr) {
    const char *colon = text ? strrchr(text, ':') : NULL;
    char host[64];
    size_t hlen;
    long port;
    if (!colon) return -1;
    hlen = (size_t)(colon - text);
    if (hlen == 0 || hlen >= sizeof(host)) return -1;
    memcpy(host, text, hlen);
    host[hlen] = '\0';
    {
        char *end = NULL;
        port = strtol(colon + 1, &end, 10);
        if (!end || *end != '\0' || port < 0 || port > 65535) return -1;
    }
    memset(addr, 0, sizeof(*addr));
    addr->sin_family = AF_INET;
    addr->sin_port = htons((unsigned short)port);
    return inet_pton(AF_INET, host, &addr->sin_addr) == 1 ? 0 : -1;
}
