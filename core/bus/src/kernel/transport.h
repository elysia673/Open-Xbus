#ifndef XIYA_KERNEL_TRANSPORT_H
#define XIYA_KERNEL_TRANSPORT_H

#include <xiya/bus/bus.h>
#include <sys/socket.h>
#include <sys/uio.h>

typedef struct xb_reader xb_reader;
/* 写侧总 deadline: 与下面的读侧半帧 deadline 对称。对端"活着但不读"(TCP 零窗口 /
 * 进程被挂起 / 模块 worker 卡死) 时 send 会无限阻塞 —— 读侧补了 deadline 而写侧没有,
 * 于是连接槽被永久占住, 客户端的 call 预算也形同虚设 (它只管读回复)。
 * 可编译期覆盖 (自检用小值)。 */
#ifndef XB_WRITE_DEADLINE_MS
#define XB_WRITE_DEADLINE_MS 30000
#endif

/* 带缓冲的读取器 (一个 fd 一个, 单线程使用); 握手阶段读行, 之后读二进制帧 */
/* 半帧总 deadline: 对端慢慢滴字节也能长期占着连接槽 (握手后有 5s open 超时, 但握手后
 * 读帧是无限等)。收不满一整帧就判超时断开。可编译期覆盖 (自检用小值)。 */
#ifndef XB_FRAME_DEADLINE_MS
#define XB_FRAME_DEADLINE_MS 30000
#endif

struct xb_reader {
    int accept_fd, received_plus_one, event_plus_one;
    int fd;
    char buf[XBUS_MAX_MESSAGE + 2];
    size_t len;
    size_t used;
    long long frame_ts; /* 当前半帧的第一字节到达时间 */
};

/* 单次非阻塞写。仅 PROGRESS 消耗字节，其余结果不改变调用方偏移。 */
typedef enum { XB_WRITE_PROGRESS, XB_WRITE_BLOCKED, XB_WRITE_INTERRUPTED, XB_WRITE_ERROR } xb_write_status;
typedef struct {
    xb_write_status status;
    size_t bytes;
} xb_write_result;

xb_write_result xb_transport_write(int fd, const void *data, size_t len);
/* pass 非空且 *pass >= 0 时附送握手描述符，event_plus_one 指向可选事件描述符加一。
 * 发送成功或放弃附送后关闭并清空，暂时阻塞或中断则保留到下次重试。 */
xb_write_result xb_transport_writev(int fd, struct iovec *vec, int count, int *pass, int *event_plus_one);
long xb_shm_send_fd(int fd, struct msghdr *msg, int flags, int pass, int event);
xbus_code xb_transport_fill(xb_reader *r, int wait_ms, int nonblock);

/* 带总 deadline 的发送。timeout_ms <= 0 一律取 XB_WRITE_DEADLINE_MS, **不允许无限写**。
 * 超时/失败时可能已写出去半个帧, 流已毒化: 返回 XBUS_ERR_PROTOCOL (致命), 调用方必须
 * 拆连接, 不能当可重试错误继续用这个 fd —— 与读侧半帧 deadline 回 PROTOCOL 同理。 */
xbus_code xb_send_line_dl(int fd, const char *data, size_t len, int timeout_ms);
xbus_code xb_send_frame_dl(int fd, const void *data, size_t len, int timeout_ms);
/* 无预算调用方的便捷入口: 取 XB_WRITE_DEADLINE_MS */
xbus_code xb_send_line(int fd, const char *data, size_t len);
xbus_code xb_send_frame(int fd, const void *data, size_t len);

#endif
