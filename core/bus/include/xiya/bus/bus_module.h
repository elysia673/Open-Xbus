/* xiya/bus/bus_module.h — 模块侧（处理请求的角色）
 *
 * 一个模块 = 投递地址(name) + handler + 可选生命周期/用户数据。handler 只收一个
 * xbus_request 大结构体, 收拢一次请求的所有操作 (读请求信息 / 设置响应 / 失败 /
 * 拿 channel / 用 ctx 槽)。总线只按地址投递, op 存不存在由 handler 自己判断/回错。
 *
 */
#ifndef XIYA_BUS_MODULE_H
#define XIYA_BUS_MODULE_H

#include <xiya/bus/bus_defs.h>
#include <xiya/bus/bus_error.h>

#ifdef __cplusplus
extern "C" {
#endif

/* ---------- 一次请求: 一个结构体收拢所有操作 ---------- */
/*
 * handler 收到 r 之后的典型操作:
 *   xbus_request_set_body(r, "{\"ok\":true}")  设置成功响应
 *   xbus_request_fail(r, XBUS_ERR_INVALID_ARG)  设置失败
 *   xbus_request_channel(r)                    拿到本模块 channel (可发通知)
 *   r->ctx[slot]                               模块私有请求级上下文
 *   r->src / r->dst / r->op / r->body          请求信息 (只读, handler 返回后失效)
 */
typedef struct xbus_request {
    /* 只读: 请求信息 (库填充, handler 内有效) */
    int kind;            /* XBUS_REQUEST / XBUS_NOTIFY / XBUS_STREAM_OPEN */
    uint64_t req_id;
    const char *src;     /* 发送方模块名 (Broker 填) */
    const char *dst;     /* 本模块名 */
    const char *op;      /* 操作名 */
    const char *body;    /* 请求 params (JSON 文本, 可能为 NULL) */
    uint32_t timeout_ms; /* 剩余预算 (毫秒); 0 = 未指定; 无限等哨兵见 bus_defs.h XB_TIMEOUT_INFINITE */
    xbus_channel *channel; /* 本模块句柄 (类似 r->connection) */

    /* 响应: 用下面两个函数设置 */
    char *reply_body;    /* 内部字段, 用 xbus_request_set_body 设置 */
    int error_code;      /* 0 = 成功; 负数 = 总线码或模块业务码 */

    /* 模块私有: 每个请求清零; 只在本 handler 内有效 (跨请求状态放 user) */
    void *ctx[XBUS_MODULE_SLOTS];
    void *user;          /* 注册模块时的 user */

    /* 内部字段: handler 调 xbus_request_defer(r) 后置 1, worker 就不再自动回 REPLY。
     * 放在结构体末尾是为了不移动上面任何字段的偏移 —— 未重编译的既有模块仍按老布局访问。 */
    int deferred;

    /* 可选业务去重元数据 (只读, 与请求其他字段同生命周期)。 */
    const char *operation_id;
    const char *operation_source;
} xbus_request;

/* 模块处理函数 */
typedef int (*xbus_module_handler)(xbus_request *r); /* 返回 0 或错误码 */

/* 设置成功响应 (body_json = NULL 表示空响应) */
xbus_code xbus_request_set_body(xbus_request *r, const char *body_json);
/* 设置失败响应 */
void xbus_request_fail(xbus_request *r, int code);
/* 声明本次 REQUEST 的回复稍后由调用方自己发 (延迟回包), worker 不再自动回 REPLY。
 *
 * 为什么需要它: 一个模块句柄只有一条 worker 线程, 循环是"读一帧 -> 调 handler -> 回 REPLY"
 * 的严格串行。handler 里做阻塞调用 (例如 join 把请求转发给本地模块再等结果) 就会把整条
 * 连接堵死 —— 期间该模块的所有 op 全部排队。defer 之后 handler 可以立刻返回, 把活儿交给
 * 自己的线程池, 并发度就不再是 1。
 *
 * 契约:
 *  - 只对 XBUS_REQUEST 有意义 (NOTIFY 本来就不回包);
 *  - **r 是 worker 的栈对象, handler 返回即失效**: 调用方必须先把要用的字段
 *    (req_id / op / body / timeout_ms) 深拷贝出来再 defer;
 *  - 稍后由调用方自己 xbus_channel_write() 一个 XBUS_REPLY, req_id 必须原样带回
 *    (模块句柄允许写 REPLY, 只有 REQUEST 被禁);
 *  - 忘了发回复 = 调用方一直等到自己超时, broker 的 pending 槽占到 TTL 才回收;
 *  - 模块句柄必须在所有延迟回复发出之后才能 close。 */
void xbus_request_defer(xbus_request *r);
/* 声明就绪 (仅 ready_gate=1 的模块需要): 发 READY 帧, broker 置位后才路由到本模块 */
xbus_code xbus_module_ready(xbus_channel *ch);
/* 拿到本模块 channel (可发通知) */
xbus_channel *xbus_request_channel(xbus_request *r);

/* 一个模块 = 投递地址 + handler + 封闭 verb/ops 声明 + 可选机器可读 contract_json。
 * ops 使用 13 个固定主 verb, 可携带非空子名 (如 execute.info); 每个 op 按主 verb 命中 verbs。
 * method_id = ops 下标 + 1。state 是 Broker 保留查询，无需声明，不占 method_id。 */
typedef struct xbus_module {
    const char *name;                 /* 投递地址, 全局唯一, 不能含 '.' */
    xbus_module_handler handler;      /* handler 和 stream_handler 至少提供一个 */
    void *user;                       /* 透传给 handler 的 r->user */
    void (*on_ready)(void *user, xbus_channel *ch); /* 可选: 注册完成 + worker 已就绪后调用 */
    void (*on_disconnect)(void *user);             /* 可选: 连接断开或 close 时调用, 最多一次 */
    uint32_t verbs;                                /* 必填: 支持的固定 verb 位 (0 = 无能力, 拒绝所有请求) */
    const char *const *ops;   /* 可选: 握手时声明的 op 表 (顺序即 method_id), NULL = 不声明 */
    int op_count;
    const char *route_prefix; /* 可选: 声明前缀路由 (仅 TCP 远端模块用; 空/NULL = 不声明) */
    int ready_gate;           /* 可选: 1=握手声明 ready:false, 调 xbus_module_ready 后才可路由 */
    int no_watch;             /* 可选: 1=代理模块, 不触发 watch 事件 (防环) */
    const char *contract_json; /* 可选: <=XBUS_CONTRACT_MAX 的 JSON object, broker 原样存储/内省 */
    const char *auth_identity; /* 可选: 受信 MQTT 网关代理的认证身份; 名称必须为 identity/local */
    /* 可选，独立于普通 handler。库在有界的后台线程中调用，返回 0 正常结束，
     * 非零终止两向传输。request 和 stream 仅在回调内有效，不得自行释放。 */
    int (*stream_handler)(xbus_request *request, xbus_stream *stream);
    /* 可选模块版本字符串，不含空格及 ASCII 控制字符，最长 XBUS_MODULE_VERSION_MAX 字节；NULL/空串在 state 中为 null。 */
    const char *version;
} xbus_module;

#define XBUS_MODULE_INIT { NULL, NULL, NULL, NULL, NULL, 0, NULL, 0, NULL, 0, 0, NULL, NULL, NULL, NULL }

/* 注册模块并启动收消息线程; on_ready 在 worker 就绪后触发。
 * 注意: start/stop 是业务能力 verb, 不随 open/close 自动调用; 用 xbus_channel_start/stop 显式触发。 */
xbus_code xbus_module_open(const char *socket_path, const xbus_module *module,
                           xbus_channel **out);


#ifdef __cplusplus
} /* extern "C" */
#endif

#endif /* XIYA_BUS_MODULE_H */
