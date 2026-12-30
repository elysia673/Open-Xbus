/* HTTP/UDP 监听钩子。broker 负责 accept/recvfrom，注册方处理协议和调度。
 * HTTP 接管连接后拥有 fd。UDP 可同步填充回复，也可复制请求和来源地址，
 * 通过 dup 的监听 fd 异步回复。默认网关在回调内只入队，队列满时直接拒绝。
 * 调用 listen_http/listen_udp 之前必须注册钩子。
 */
#ifndef XIYA_BUS_ACCESS_H
#define XIYA_BUS_ACCESS_H

#include <xiya/bus/bus_defs.h>
#include <xiya/bus/bus_error.h>

#include <stddef.h>

#ifdef __cplusplus
extern "C" {
#endif

struct sockaddr; /* 只为声明 peer 指针, 不引入系统头 */

enum xbus_access_transport {
    XBUS_ACCESS_UNIX = 0,
    XBUS_ACCESS_TCP = 1,
    XBUS_ACCESS_HTTP = 2,
    XBUS_ACCESS_UDP = 3
};

typedef struct xbus_access_request {
    int transport;               /* enum xbus_access_transport */
    int fd;                      /* HTTP: 已 accept 的连接, 请求未读; UDP: 借用监听 fd，仅本次回调有效，异步回包需 dup */
    const struct sockaddr *peer; /* UDP: 数据报来源地址; HTTP: NULL */
    size_t peer_len;
    const char *data;            /* UDP: 数据报字节 (已 NUL 结尾); HTTP: NULL */
    size_t data_len;
} xbus_access_request;

typedef struct xbus_access_reply {
    char *data;     /* UDP: malloc 的回复字节, broker sendto 后 free; HTTP: 忽略 */
    size_t data_len;
} xbus_access_reply;

/* 返回 0 = 已接管 (HTTP: fd 归注册方, broker 不再 close 它; UDP: rep 已填、异步回复或丢弃);
 * 返回非 0 = 拒绝处理, broker 自己回一个明确的错误 (HTTP 503 / UDP 错误信封) 并关闭 HTTP 连接。
 * 不会退回任何内置实现 —— broker 里没有第二份信封解析。 */
typedef int (*xbus_access_fn)(void *ctx, const xbus_access_request *req,
                              xbus_access_reply *rep);

/* 注册接入钩子: 必须在 xbus_broker_listen_http/udp 之前 (之后返回 INVALID_STATE),
 * 这样 accept 线程创建时钩子已就位。
 * fn == NULL 是**注销**, 任何时候都允许: 之后新到的请求回 503 (HTTP) / 错误信封 (UDP),
 * 不再调用注册方 (broker 内**没有**内置信封实现, 见上), 于是注册方可以安全销毁。
 * 注销等待已经进入钩子的回调退出，异步任务由注册方自行停止。
 * 禁止从钩子内部注销。销毁 broker 之前应先停止网关。 */
xbus_code xbus_broker_set_access(xbus_broker *b, xbus_access_fn fn, void *ctx);

#ifdef __cplusplus
} /* extern "C" */
#endif

#endif /* XIYA_BUS_ACCESS_H */
