/* 本机 RPC trace，独立于网络协议。构建时 XBUS_ENABLE_TRACE=ON 提供。 */
#ifndef XIYA_BUS_TRACE_H
#define XIYA_BUS_TRACE_H

#include <xiya/bus/bus_message.h>
#include <xiya/bus/bus_broker.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef struct xbus_trace xbus_trace;
#define XBUS_TRACE_MAX_READERS 4
#define XBUS_TRACE_MAX_BODY 4096
#define XBUS_TRACE_CAPACITY 256 /* 每个订阅的各 Reactor 和本地直投环独立计数 */

typedef struct xbus_trace_options {
    const char *const *modules; /* 被调用方的名称白名单，订阅时复制 */
    size_t module_count;
    size_t max_body_bytes; /* 0 只记录元数据；超过限制整段省略 */
} xbus_trace_options;

/* 消费者拥有完整副本。route_id 用于配对，未入表为 0；正常回复的 op 可为空。
 * generated 表示 Broker 代答或终止配对，不保证调用方已经收到了响应。 */
typedef struct xbus_trace_event {
    int64_t time_ms;
    uint64_t req_id, route_id;
    uint32_t caller_mid, target_mid, method_id;
    unsigned shard;
    int kind, code, generated;
    size_t size, body_size;
    char caller[65], module[65], op[65];
    char body[XBUS_TRACE_MAX_BODY + 1];
} xbus_trace_event;

xbus_code xbus_trace_subscribe(xbus_broker *broker, const xbus_trace_options *options,
                               xbus_trace **out);
/* 每个句柄一个消费线程，非阻塞。按订阅内事件序号合并分片。1 有记录，0 为空。 */
int xbus_trace_next(xbus_trace *trace, xbus_trace_event *out);
uint64_t xbus_trace_dropped(const xbus_trace *trace);
/* 销毁 Broker 前先 stop，返回后不会再生产，允许继续读取剩余事件。
 * 生命周期操作由所有者串行调用，destroy 前必须结束所有读取。 */
void xbus_trace_stop(xbus_trace *trace);
void xbus_trace_destroy(xbus_trace *trace);

#ifdef __cplusplus
}
#endif
#endif
