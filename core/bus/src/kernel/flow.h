#ifndef XIYA_KERNEL_FLOW_H
#define XIYA_KERNEL_FLOW_H

#include <xiya/bus/bus.h>

/* Broker 侧的流空闲预算。 */
#ifndef XB_STREAM_IDLE_MS
#define XB_STREAM_IDLE_MS 30000
#endif
/* 每个客户端只有一个读者。模块可同时服务多个客户端。流状态由 gid
 * 所在分片维护，反向索引只用于定位，进入分片后仍须验证双方身份。 */
typedef struct {
    long long expires;
    uint32_t credit[2], next[2], remaining;
    unsigned ended;
    int automatic;
} xb_stream_route;

/* 已校验的续帧。dir 为 0 表示调用方向模块发送，为 1 表示模块向调用方发送。
 * IGNORE 和 INVALID 均不改变窗口。只有投递成功后才执行 WAIT_REPLY 或 FINISH。 */
typedef enum {
    XB_FLOW_FORWARD, XB_FLOW_IGNORE, XB_FLOW_INVALID, XB_FLOW_WAIT_REPLY, XB_FLOW_FINISH
} xb_flow_action;
xb_flow_action xb_flow_step(xb_stream_route *s, unsigned dir, const xbus_message *msg);

#endif
