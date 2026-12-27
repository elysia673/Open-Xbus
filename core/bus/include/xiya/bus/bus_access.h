/* xiya/bus/bus_access.h — 接入缝（C 侧只到 accept/recvfrom, 协议解析交给注册方）
 *
 * 目标边界 (见 docs/bus-architecture.html 第 8 节): 总线内部一律二进制 64K 帧,
 * JSON/REST 属于框外的 C++ 接入层。本钩子就是那条缝:
 *   - HTTP: broker accept 后把 fd 原样交出, 不做任何 framing 解析;
 *   - UDP:  broker recvfrom 后把 (数据报字节 + peer 地址) 交出, 回复由 broker sendto。
 *
 * **钩子是必需的, 不是可选覆盖**: broker 内不再保留第二份信封实现。HTTP 与 UDP 的 JSON
 * 信封一致，注册方也负责 HTTP 分块传输和 UDP 流会话。HTTPS、
 * timeout_ms 预算、超大 body 的 413 也都只在那一份里。所以 listen_http/listen_udp 在未注册
 * 钩子时直接返回 INVALID_STATE —— 不允许出现"传输开着但没有协议层"的状态。
 *
 * UDP 钩子在 broker 单 accept 线程里**同步**执行, 因此用 max_udp_call_timeout_ms 限制单请求
 * 最大预算, 避免一条长请求长期堵住整个端口。它是队头阻塞的时长护栏, 不是并发 worker 池。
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
    int fd;                      /* HTTP: 已 accept 的连接, 请求未读; UDP: -1 */
    const struct sockaddr *peer; /* UDP: 数据报来源地址; HTTP: NULL */
    size_t peer_len;
    const char *data;            /* UDP: 数据报字节 (已 NUL 结尾); HTTP: NULL */
    size_t data_len;
} xbus_access_request;

typedef struct xbus_access_reply {
    char *data;     /* UDP: malloc 的回复字节, broker sendto 后 free; HTTP: 忽略 */
    size_t data_len;
} xbus_access_reply;

/* 返回 0 = 已接管 (HTTP: fd 归注册方, broker 不再 close 它; UDP: rep 已填或故意不回);
 * 返回非 0 = 拒绝处理, broker 自己回一个明确的错误 (HTTP 503 / UDP 错误信封) 并关掉 fd。
 * 不会退回任何内置实现 —— broker 里没有第二份信封解析。 */
typedef int (*xbus_access_fn)(void *ctx, const xbus_access_request *req,
                              xbus_access_reply *rep);

/* 注册接入钩子: 必须在 xbus_broker_listen_http/udp 之前 (之后返回 INVALID_STATE),
 * 这样 accept 线程创建时钩子已就位。
 * fn == NULL 是**注销**, 任何时候都允许: 之后新到的请求回 503 (HTTP) / 错误信封 (UDP),
 * 不再调用注册方 (broker 内**没有**内置信封实现, 见上), 于是注册方可以安全销毁。
 * 注销不覆盖"已经进入 hook 内部的那一次调用"—— 完全安全的顺序
 * 仍是 xbus_broker_stop() + join serve 线程, 再销毁注册方。 */
xbus_code xbus_broker_set_access(xbus_broker *b, xbus_access_fn fn, void *ctx);

#ifdef __cplusplus
} /* extern "C" */
#endif

#endif /* XIYA_BUS_ACCESS_H */
