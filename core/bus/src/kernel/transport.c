#include "transport.h"
#include "../bus_local.h"
#include <errno.h>
#include <fcntl.h>
#include <poll.h>
#include <string.h>
#include <unistd.h>

/* 编译期选择非阻塞 I/O 实现。重试、超时和 fd 所有权始终由这一层管理。 */
#ifdef XB_TRANSPORT_BACKEND_HEADER
#include XB_TRANSPORT_BACKEND_HEADER
#else
#include "transport_posix.h"
#endif

#ifdef MSG_NOSIGNAL
#define XB_SEND_FLAGS (MSG_DONTWAIT | MSG_NOSIGNAL)
#else
#define XB_SEND_FLAGS MSG_DONTWAIT
#endif

long xb_shm_send_fd(int fd, struct msghdr *msg, int flags, int pass, int event) {
    union { struct cmsghdr align; char buf[CMSG_SPACE(2 * sizeof(int))]; } control = {0};
    int fds[] = {pass, event};
    size_t len = event >= 0 ? sizeof fds : sizeof(int);
    msg->msg_control = control.buf;
    msg->msg_controllen = CMSG_SPACE(len);
    struct cmsghdr *c = CMSG_FIRSTHDR(msg);
    c->cmsg_level = SOL_SOCKET;
    c->cmsg_type = SCM_RIGHTS;
    c->cmsg_len = CMSG_LEN(len);
    memcpy(CMSG_DATA(c), fds, len);
    return xb_io_sendmsg(fd, msg, flags);
}

/* 仅在握手 ACK 和确认时接收附带的 fd。截断或额外的描述符必须逐个关闭。 */
static long xb_shm_recv_fd(xb_reader *r, int flags) {
    union { struct cmsghdr align; char buf[CMSG_SPACE(4 * sizeof(int))]; } control;
    struct iovec vec = {r->buf + r->len, sizeof r->buf - 1 - r->len};
    struct msghdr msg = {.msg_iov = &vec, .msg_iovlen = 1,
                         .msg_control = control.buf, .msg_controllen = sizeof control.buf};
#ifdef MSG_CMSG_CLOEXEC
    flags |= MSG_CMSG_CLOEXEC;
#endif
    ssize_t n = xb_io_recvmsg(r->fd, &msg, flags);
    if (n <= 0) return n;
    for (struct cmsghdr *c = CMSG_FIRSTHDR(&msg); c; c = CMSG_NXTHDR(&msg, c)) {
        if (c->cmsg_level != SOL_SOCKET || c->cmsg_type != SCM_RIGHTS ||
            c->cmsg_len < CMSG_LEN(sizeof(int))) continue;
        size_t count = (c->cmsg_len - CMSG_LEN(0)) / sizeof(int);
        for (size_t i = 0; i < count; ++i) {
            int received;
            memcpy(&received, (char *)CMSG_DATA(c) + i * sizeof(int), sizeof received);
            int *dest = i == 0 ? &r->received_plus_one : &r->event_plus_one;
            if (count > (r->accept_fd == 2 ? 2u : 1u) || *dest || (msg.msg_flags & MSG_CTRUNC) ||
                fcntl(received, F_SETFD, FD_CLOEXEC)) close(received);
            else *dest = received + 1;
        }
    }
    return n;
}

static xb_write_result write_result(ssize_t n) {
    if (n > 0) return (xb_write_result){XB_WRITE_PROGRESS, (size_t)n};
    if (n < 0 && errno == EINTR) return (xb_write_result){XB_WRITE_INTERRUPTED, 0};
    if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK))
        return (xb_write_result){XB_WRITE_BLOCKED, 0};
    return (xb_write_result){XB_WRITE_ERROR, 0};
}

xb_write_result xb_transport_write(int fd, const void *data, size_t len) {
    return write_result(xb_io_send(fd, data, len, XB_SEND_FLAGS));
}

xb_write_result xb_transport_writev(int fd, struct iovec *vec, int count, int *pass, int *event_plus_one) {
    struct msghdr hdr = {.msg_iov = vec, .msg_iovlen = count};
    if (pass && *pass >= 0) {
        ssize_t n = xb_shm_send_fd(fd, &hdr, XB_SEND_FLAGS, *pass, *event_plus_one - 1);
#ifdef __APPLE__
        /* Darwin 的 Unix 流套接字写满时，附带 SCM_RIGHTS 也可能返回 EMSGSIZE。
         * 可写时再试一次，区分刚恢复的空间和确实无法发送的控制消息。 */
        if (n < 0 && errno == EMSGSIZE) {
            struct pollfd out = {.fd = fd, .events = POLLOUT};
            int ready = xb_io_poll(&out, 1, 0);
            if (!ready) return (xb_write_result){XB_WRITE_BLOCKED, 0};
            if (ready < 0 && errno == EINTR) return (xb_write_result){XB_WRITE_INTERRUPTED, 0};
            if (ready > 0 && (out.revents & POLLOUT))
                n = xb_shm_send_fd(fd, &hdr, XB_SEND_FLAGS, *pass, *event_plus_one - 1);
        }
#endif
        xb_write_result result = write_result(n);
        if (result.status == XB_WRITE_BLOCKED || result.status == XB_WRITE_INTERRUPTED) return result;
        if (*event_plus_one) close(*event_plus_one - 1);
        *event_plus_one = 0;
        close(*pass);
        *pass = -1;
        if (result.status == XB_WRITE_PROGRESS) return result;
        /* 附送失败时 ACK 仍可用普通帧，不能重发已写出的字节。 */
        return xb_transport_write(fd, vec[0].iov_base, vec[0].iov_len);
    }
    if (count == 1) return xb_transport_write(fd, vec[0].iov_base, vec[0].iov_len);
    return write_result(xb_io_sendmsg(fd, &hdr, XB_SEND_FLAGS));
}

/* 墙钟总 deadline 内写完 len 字节 (fd 必须已非阻塞)。
 * 返回 0 成功; -1 对端/IO 错误; -2 总预算耗尽。
 * 慢读对端每次收 1 字节时, 每次 send 都能推进一点点于是立刻返回 —— 单次 send 永远不超时,
 * 整帧却永远写不完。唯一的界就是这里的墙钟 deadline。
 * -2 时很可能已写出去半个帧, 流已毒化 —— 调用方必须拆连接, 不能复用这个 fd。 */
static int send_all(int fd, const char *data, size_t len, long long deadline) {
    size_t off = 0;
    while (off < len) {
        if (xb_now_ms() >= deadline) return -2;
        xb_write_result result = xb_transport_write(fd, data + off, len - off);
        if (result.status == XB_WRITE_PROGRESS) {
            off += result.bytes;
            continue;
        }
        if (result.status == XB_WRITE_INTERRUPTED) continue;
        if (result.status == XB_WRITE_ERROR) return -1;

        /* 只有发送缓冲区暂时写不进时才等可写。短写、中断和唤醒都沿用原截止时间。 */
        long long left = deadline - xb_now_ms();
        if (left <= 0) return -2;
        struct pollfd pfd = {.fd = fd, .events = POLLOUT};
        int pr = xb_io_poll(&pfd, 1, (int)left);
        if (pr == 0) return -2;
        if (pr < 0 && errno != EINTR) return -1;
    }
    return 0;
}

static int write_budget(int timeout_ms) {
    return timeout_ms > 0 ? timeout_ms : (int)XB_WRITE_DEADLINE_MS;
}

/* IO 错误保持原来的 UNAVAILABLE (对端没了); 只有总预算耗尽才回 PROTOCOL ——
 * 后者意味着"帧写了一半", 是流毒化而不是对端消失, 两者要能分开。
 *
 * 取舍 (明知且有意为之): 预算耗尽时**即使一个字节都没写出去** (off==0, 流其实没毒化)
 * 也照样回 PROTOCOL 并由调用方拆连接, 不做"零字节则可重试"的细分。理由: 默认上限是 30s,
 * 瞬时的缓冲占满早在几十微秒内就排空了 —— 能整整 30s 一个字节都写不进去, 说明对端
 * 是真的卡住而不是忙一下, 保留这条连接只会让下一次调用继续失败。拆掉让网关 pool_replace
 * 自愈反而更干净。若将来把默认上限调到很小, 这条取舍要重新评估。 */
static xbus_code send_rc(int rc) {
    return rc == -2 ? XBUS_ERR_PROTOCOL : XBUS_ERR_UNAVAILABLE;
}

xbus_code xb_send_line_dl(int fd, const char *data, size_t len, int timeout_ms) {
    long long deadline;
    int rc;
    if (len > XBUS_MAX_MESSAGE) return XBUS_ERR_TOO_LARGE;
    deadline = xb_now_ms() + write_budget(timeout_ms);
    rc = send_all(fd, data, len, deadline);
    if (rc != 0) return send_rc(rc);
    rc = send_all(fd, "\n", 1, deadline);
    if (rc != 0) return send_rc(rc);
    return XBUS_OK;
}

xbus_code xb_send_frame_dl(int fd, const void *data, size_t len, int timeout_ms) {
    int rc;
    if (len > XBUS_MAX_MESSAGE) return XBUS_ERR_TOO_LARGE;
    if (data == NULL && len != 0) return XBUS_ERR_INVALID_ARG;
    rc = send_all(fd, (const char *)data, len, xb_now_ms() + write_budget(timeout_ms));
    return rc == 0 ? XBUS_OK : send_rc(rc);
}

xbus_code xb_send_line(int fd, const char *data, size_t len) {
    return xb_send_line_dl(fd, data, len, XB_WRITE_DEADLINE_MS);
}

xbus_code xb_send_frame(int fd, const void *data, size_t len) {
    return xb_send_frame_dl(fd, data, len, XB_WRITE_DEADLINE_MS);
}

/* 事件循环已等过可读，直接尝试 recv。同步读保留 poll 和原截止时间。
 * 中断和伪唤醒回到解析循环重新计算剩余时间，不在这里重启整个超时。 */
xbus_code xb_transport_fill(xb_reader *r, int wait_ms, int nonblock) {
    if (r->len >= sizeof(r->buf) - 1) return XBUS_ERR_TOO_LARGE;
    if (!nonblock) {
        struct pollfd pfd = {.fd = r->fd, .events = POLLIN};
        int pr = xb_io_poll(&pfd, 1, wait_ms);
        if (!pr) return XBUS_ERR_TIMEOUT;
        if (pr < 0) return errno == EINTR ? XBUS_OK : XBUS_ERR_UNAVAILABLE;
    }
    int flags = nonblock ? MSG_DONTWAIT : 0;
    ssize_t n = r->accept_fd ? xb_shm_recv_fd(r, flags) :
        xb_io_recv(r->fd, r->buf + r->len, sizeof(r->buf) - 1 - r->len, flags);
    if (!n) return XBUS_ERR_CLOSED;
    if (n < 0) {
        if (errno == EINTR) return XBUS_OK;
        if (errno == EAGAIN || errno == EWOULDBLOCK)
            return nonblock ? XBUS_ERR_TIMEOUT : XBUS_OK;
        return XBUS_ERR_UNAVAILABLE;
    }
    r->len += (size_t)n;
    r->buf[r->len] = '\0';
    return XBUS_OK;
}
