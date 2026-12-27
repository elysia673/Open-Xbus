/* core/bus/src/bus_net.c — Unix socket + 二进制帧收发 (纯 C); 握手阶段仍用一行 JSON */
#include "bus_internal.h"

#include <errno.h>
#include <fcntl.h>
#include <netdb.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <stdio.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <time.h>
#include <unistd.h>

void xb_set_nosigpipe(int fd) {
#ifdef SO_NOSIGPIPE
    int one = 1;
    setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &one, sizeof(one));
#else
    (void)fd;
#endif
}

long long xb_now_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (long long)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

static long long now_ms(void) { return xb_now_ms(); }

/* 总线帧 socket 一律非阻塞。
 * 为什么不用 SO_SNDTIMEO 兜单次 send: **macOS 上它对 AF_UNIX 完全不生效** (实测: 对端
 * 每 20ms 读 1 字节, 设了 200ms 的 SO_SNDTIMEO, 一次 60KB 的 send 阻塞 3s 仍不返回)。
 * 而 poll(POLLOUT) 只保证"有一点空间", 不保证够写多少 —— 阻塞 fd 上 send(60KB) 会一直
 * 等到全部写完, 墙钟 deadline 的检查根本轮不到。所以必须非阻塞: send 立刻返回
 * short count / EAGAIN, 由 send_all 的循环去检查总 deadline。
 * 读侧同样是 poll + recv, 只需把 EAGAIN 当"暂无数据"重试 (见下面两个 reader)。 */
int xb_set_nonblock(int fd) {
    const int flags = fcntl(fd, F_GETFL, 0);
    return flags < 0 ? -1 : fcntl(fd, F_SETFL, flags | O_NONBLOCK);
}

static void reader_compact(xb_reader *r) {
    if (r->used == 0) return;
    if (r->used == r->len) {
        r->len = 0;
        r->used = 0;
        return;
    }
    memmove(r->buf, r->buf + r->used, r->len - r->used);
    r->len -= r->used;
    r->used = 0;
}

/* 握手与帧接收共用缓冲区和调用预算。只在需要更多字节时压紧缓冲。 */
static xbus_code reader_next(xb_reader *r, char **line, const uint8_t **frame,
                             size_t *frame_len, int timeout_ms) {
    long long deadline = timeout_ms > 0 ? now_ms() + timeout_ms : 0;
    for (;;) {
        size_t avail = r->len - r->used, size;
        char *data = r->buf + r->used;
        xb_parse_result result = line ? xb_parse_line(data, avail, &size)
                                      : xb_parse_frame((const uint8_t *)data, avail, &size);
        if (result == XB_PARSE_INVALID) return XBUS_ERR_PROTOCOL;
        if (result == XB_PARSE_OVERSIZE) return XBUS_ERR_TOO_LARGE;
        if (result == XB_PARSE_READY) {
            r->used += size;
            if (r->used == r->len) r->len = r->used = 0;
            if (line) {
                data[size - 1] = '\0';
                *line = data;
                return data[0] ? XBUS_OK : XBUS_ERR_INVALID_ARG;
            }
            /* 已收齐的帧优先交付，应用处理上一帧的耗时不算半帧超时。 */
            *frame = (const uint8_t *)data;
            *frame_len = size;
            r->frame_ts = r->len ? now_ms() : 0;
            return XBUS_OK;
        }

        reader_compact(r);
        long long now = (timeout_ms > 0 || (!line && avail)) ? now_ms() : 0;
        int frame_wait = 0;
        int wait_ms = timeout_ms < 0 ? -1 : timeout_ms;
        if (timeout_ms > 0) wait_ms = deadline > now ? (int)(deadline - now) : 0;
        if (!line) {
            if (!avail) r->frame_ts = 0;
            else {
                if (!r->frame_ts) r->frame_ts = now;
                long long remaining = XB_FRAME_DEADLINE_MS - (now - r->frame_ts);
                if (remaining <= 0) {
                    r->len = r->used = 0;
                    return XBUS_ERR_PROTOCOL;
                }
                if (wait_ms < 0 || remaining <= wait_ms) {
                    wait_ms = (int)remaining;
                    frame_wait = 1;
                }
            }
        }
        xbus_code rc = xb_transport_fill(r, wait_ms, timeout_ms == 0);
        /* 半帧预算限制了本次等待时，回到上方核对绝对时间并报告协议错误。 */
        if (frame_wait && rc == XBUS_ERR_TIMEOUT) continue;
        if (rc != XBUS_OK) return rc;
    }
}

xbus_code xb_reader_read(xb_reader *r, char **line, int timeout_ms) {
    if (!r || !line) return XBUS_ERR_INVALID_ARG;
    *line = NULL;
    return reader_next(r, line, NULL, NULL, timeout_ms);
}

xbus_code xb_reader_read_frame(xb_reader *r, const uint8_t **frame, size_t *frame_len,
                               int timeout_ms) {
    if (!r || !frame || !frame_len) return XBUS_ERR_INVALID_ARG;
    *frame = NULL;
    *frame_len = 0;
    return reader_next(r, NULL, frame, frame_len, timeout_ms);
}

/* TCP 连接 (getaddrinfo + 非阻塞 connect + 3s 超时); 成功后**保持非阻塞**并禁 Nagle。
 * 保持非阻塞是写侧 deadline 的前提, 见 xb_set_nonblock 的说明。 */
xbus_code xb_connect_tcp(const char *host, int port, int *out_fd) {
    struct addrinfo hints;
    struct addrinfo *res = NULL;
    struct addrinfo *it;
    char portbuf[16];
    int fd = -1;
    *out_fd = -1;
    if (!host || host[0] == '\0' || port <= 0 || port > 65535) return XBUS_ERR_INVALID_ARG;
    memset(&hints, 0, sizeof(hints));
    hints.ai_family = AF_INET;
    hints.ai_socktype = SOCK_STREAM;
    snprintf(portbuf, sizeof(portbuf), "%d", port);
    if (getaddrinfo(host, portbuf, &hints, &res) != 0) return XBUS_ERR_UNAVAILABLE;
    for (it = res; it != NULL; it = it->ai_next) {
        int rc;
        fd = socket(it->ai_family, it->ai_socktype, it->ai_protocol);
        if (fd < 0) continue;
        {
            const int flags = fcntl(fd, F_GETFL, 0);
            if (flags >= 0) (void)fcntl(fd, F_SETFL, flags | O_NONBLOCK);
        }
        rc = connect(fd, it->ai_addr, it->ai_addrlen);
        if (rc != 0 && errno == EINPROGRESS) {
            struct pollfd pfd;
            pfd.fd = fd;
            pfd.events = POLLOUT;
            pfd.revents = 0;
            if (poll(&pfd, 1, 3000) > 0) {
                int soerr = 0;
                socklen_t slen = sizeof(soerr);
                if (getsockopt(fd, SOL_SOCKET, SO_ERROR, &soerr, &slen) == 0 && soerr == 0) {
                    rc = 0;
                }
            }
        }
        if (rc == 0) {
            /* 不再恢复阻塞模式: 写侧 deadline 依赖非阻塞 (见 xb_set_nonblock) */
            {
                int one = 1;
                (void)setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
            }
            xb_set_nosigpipe(fd);
            xb_set_nonblock(fd);
            break;
        }
        close(fd);
        fd = -1;
    }
    freeaddrinfo(res);
    if (fd < 0) return XBUS_ERR_UNAVAILABLE;
    *out_fd = fd;
    return XBUS_OK;
}

xbus_code xb_connect_unix(const char *path, int *out_fd) {
    return xb_connect_unix_until(path, out_fd, now_ms() + XB_OPEN_TIMEOUT_MS);
}

xbus_code xb_connect_unix_until(const char *path, int *out_fd, long long deadline) {
    struct sockaddr_un addr;
    *out_fd = -1;
    if (!path || !path[0] || strlen(path) >= sizeof(addr.sun_path)) return XBUS_ERR_INVALID_ARG;
    if (deadline <= now_ms()) return XBUS_ERR_TIMEOUT;
    int fd = socket(AF_UNIX, SOCK_STREAM, 0);
    if (fd < 0) return XBUS_ERR_UNAVAILABLE;
    int flags = fcntl(fd, F_GETFL, 0);
    if (flags < 0 || fcntl(fd, F_SETFL, flags | O_NONBLOCK) < 0) goto failed;
    memset(&addr, 0, sizeof(addr));
    addr.sun_family = AF_UNIX;
    snprintf(addr.sun_path, sizeof(addr.sun_path), "%s", path);
    if (connect(fd, (struct sockaddr *)&addr, sizeof(addr)) != 0) {
        /* Linux Unix socket 队列满时 EAGAIN 表示连接未建立，不能当作 EINPROGRESS。 */
        if (errno != EINPROGRESS) goto failed;
        struct pollfd pfd = {fd, POLLOUT, 0};
        for (;;) {
            long long left = deadline - now_ms();
            int n = left > 0 ? poll(&pfd, 1, (int)left) : 0;
            if (n < 0 && errno == EINTR) continue;
            if (!n) { close(fd); return XBUS_ERR_TIMEOUT; }
            int error = 0;
            socklen_t len = sizeof(error);
            if (n < 0 || getsockopt(fd, SOL_SOCKET, SO_ERROR, &error, &len) || error)
                goto failed;
            break;
        }
    }
    xb_set_nosigpipe(fd);
    *out_fd = fd;
    return XBUS_OK;
failed:
    close(fd);
    return XBUS_ERR_UNAVAILABLE;
}
