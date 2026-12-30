/* xiya/bus/bus_broker.h — Broker（总线进程, 路由消息的角色）
 *
 * broker 创建/监听/运行/销毁, 以及运行计数与注册表内省。三个传输入口:
 * Unix (本机背板) / HTTP (REST) / UDP (发现/JSON-RPC)。
 * HTTP/UDP 的协议解析在接入缝 (bus_access.h), 必须先 xbus_broker_set_access 注册钩子。
 */
#ifndef XIYA_BUS_BROKER_H
#define XIYA_BUS_BROKER_H

#include <xiya/bus/bus_defs.h>
#include <xiya/bus/bus_error.h>

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/* ---------- 运行计数与内省 ---------- */
/* Broker 运行计数快照: 连接/模块/pending 在锁内读, 其余是原子计数。 */
typedef struct xbus_broker_stats {
    uint64_t conns;
    uint64_t modules;
    uint64_t pending;
    uint64_t requests;
    uint64_t replies;
    uint64_t notifies;
    uint64_t errors;       /* 包含流路由失败，每条失败路由计一次，主动取消除外。 */
    uint64_t drops;        /* 无目标; 或 REQUEST/REPLY/流帧/控制错误帧找到目标但出站投递失败。
                            * REPLY 投递失败意味着调用结果未知, 绝不做透明重试。 */
    uint64_t notify_drops; /* NOTIFY 找到目标但投递不出去: 队列满 / 连接正在关。
                            * NOTIFY 没有回复通道, 调用方永远不知道丢了, 只能靠这个数。 */
    /* 成功跨分片借用一次，同时记录一次回收和一次补充。 */
    uint64_t refills;  /* 执行分片余额不足，由其他分片补充的次数。 */
    uint64_t collects; /* 收回其他分片闲置额度的次数。 */
    /* 归还额度时遇到分片冻结而进入预算锁的次数。 */
    uint64_t release_slows;
} xbus_broker_stats;

int xbus_broker_stats_get(const xbus_broker *b, xbus_broker_stats *out);

/* 模板 RPC 热点快照，按 Broker 隔离。位图的位号随连接生命周期复用。 */
typedef struct xbus_hot_stats {
    uint64_t modules, ready, routes, pending, bytes;
    uint64_t samples, promotions, hits, evictions, fallbacks, timeouts;
    /* 共享内存的模块、路由及在途位图，独立于同进程直投计数。 */
    uint64_t shared_modules, shared_routes, shared_pending;
    uint64_t shared_bytes, shared_hits, shared_fallbacks, shared_replies;
    uint64_t pipeline_bytes, pipeline_hits, pipeline_pending;
    uint64_t ring_pending, ring_wakes, pipeline_rejected, enabled;
} xbus_hot_stats;
/* 关闭后新调用回到帧路径，已投递的请求继续完成。 */
int xbus_broker_set_hot_enabled(xbus_broker *broker, int enabled);
int xbus_broker_hot_stats(const xbus_broker *broker, xbus_hot_stats *out);

/* 当前连接代际的拓扑快照。上下游掩码只包含同一 Broker 的模块工作线程。
 * 普通客户端没有模块槽，但其调用仍计入目标的 incoming_routes。 */
typedef struct xbus_hot_station {
    uint32_t mid, slot;
    uint64_t upstream, downstream, incoming_routes, outgoing_routes;
} xbus_hot_station;
int xbus_broker_hot_station(const xbus_broker *broker, const char *name, xbus_hot_station *out);

/* JSON 预填池以模块位号和完整 mid 绑定。区间是逻辑槽号 [begin, end)，
 * prepared 只统计当前布局的已预填槽。缩容前借出的槽随最后一个使用者归还。 */
typedef struct xbus_json_cache_stats {
    uint32_t mid, slot;
    size_t budget, begin, end, prepared, busy, templates;
    uint64_t uses, hits, misses, generation;
    double heat;
} xbus_json_cache_stats;
int xbus_broker_json_cache_stats(const xbus_broker *broker, const char *name, xbus_json_cache_stats *out);
/* 0 关闭预填。调整不取消在途请求，也不限制投递数量。 */
int xbus_broker_set_json_cache_slots(xbus_broker *broker, size_t slots);

/* 接入层健康状态上报 (F-06)。MQTT/watch 状态在 C++ 网关侧而 broker 是 C,
 * 由网关在状态变化时写入, read target="health" 读取。纯数值, 无回调生命周期问题。
 * mqtt_enabled=0 表示未启用 MQTT, 此时不因 MQTT 缺失判 degraded。 */
void xbus_broker_set_access_health(xbus_broker *b, int mqtt_enabled,
                                   int mqtt_connected, int proxy_count);

/* F-06: 各设备上报的 watch 缺口/对账计数聚合。网关解析设备 retained status 后写入。 */
void xbus_broker_set_watch_health(xbus_broker *b, uint64_t watch_gaps,
                                  uint64_t reconciles, int64_t last_reconcile_ok_ms);

/* 当前注册表快照: 把至多 max_names 个模块名拷进 names (每条 cap_per_name 字节);
 * 返回实际拷贝个数。内省/发现用, 持锁时间 = 一次拷贝。 */
int xbus_broker_modules(const xbus_broker *b, char *names, size_t cap_per_name, int max_names);

/* ---------- 生命周期 ----------
 * 一次性: create -> listen -> serve -> stop -> (join serve 线程) -> destroy。
 * stop 清理过的 broker **不得再 listen** (返回 INVALID_STATE): 清理标志不复位,
 * 二次 serve 的 stop/destroy 会跳过收尾, 可能访问已释放的资源。
 * 需要重启就新建一个 broker (与进程级重启一致)。 */
xbus_broker *xbus_broker_create(void);
/* 在 create 之后、listen 之前设置本地 I/O 线程总数，包含 serve 线程，默认 1。 */
#define XBUS_BROKER_MAX_REACTORS 4
xbus_code xbus_broker_set_reactors(xbus_broker *b, unsigned count);
/* 只影响新连接。配置时机与 set_reactors 相同。 */
typedef enum { XBUS_ROUND_ROBIN, XBUS_LEAST_CONNECTIONS } xbus_scheduler;
xbus_code xbus_broker_set_scheduler(xbus_broker *b, xbus_scheduler policy);

/* 宿主按模块地址指定下次注册的策略。零初始化保留旧行为，传 NULL 移除。
 * reactor_plus_one 是首选事务分片编号加一，0 为自动。不会迁移 fd。 */
#define XBUS_MODULE_PENDING_LIMIT 65536u
#define XBUS_CALLER_RATE_LIMIT 1000000u
#define XBUS_MODULE_STREAM_LIMIT 32u
#define XBUS_MODULE_QUEUE_LIMIT (64u * 1024u * 1024u)
typedef struct {
    unsigned max_pending, max_queue_bytes, max_streams;
    unsigned reactor_plus_one;
    int disable_stream, disable_shared_memory;
    unsigned max_pending_per_caller; /* 同一调用连接到本模块，跨分片合计 */
    unsigned caller_rate, caller_burst; /* 每秒令牌数和桶深，省略桶深默认一秒 */
    unsigned fair_quantum_bytes; /* 0 保持 FIFO，否则为 256..65536 */
    unsigned control_weight; /* 启用公平队列时 open/close/start/stop 的权重，0 等同 1 */
    unsigned queue_high_bytes, queue_low_bytes; /* 两者均为 0 时关闭水位控制 */
} xbus_module_policy;
/* 检查实际分片数和构建上限，不改变当前策略。 */
xbus_code xbus_broker_check_module_policy(xbus_broker *b, const xbus_module_policy *policy);
xbus_code xbus_broker_set_module_policy(xbus_broker *b, const char *name, const xbus_module_policy *policy);

xbus_code xbus_broker_listen(xbus_broker *b, const char *socket_path);
/* HTTP 接入: JSON 信封, bind_addr 形如 "127.0.0.1:0" (0=系统分配) */
xbus_code xbus_broker_listen_http(xbus_broker *b, const char *bind_addr);
int xbus_broker_http_port(const xbus_broker *b);
/* UDP 接入协议: 一条数据报一条 JSON-RPC; 一次性、不注册; 回复发回源地址。
 * 与 HTTP 共用同一层信封协议, 同样**必须先注册钩子** (bus_access.h), 否则返回 INVALID_STATE。 */
xbus_code xbus_broker_listen_udp(xbus_broker *b, const char *bind_addr);
int xbus_broker_udp_port(const xbus_broker *b);

void xbus_broker_serve(xbus_broker *b);
/* 请求停止: 只置停止标志; serve 事件循环定期检查标志并负责清理,
 * 调用方随后 pthread_join 跑 serve 的线程即可。 */
void xbus_broker_stop(xbus_broker *b);
int xbus_broker_running(const xbus_broker *b);
void xbus_broker_destroy(xbus_broker *b);

#ifdef __cplusplus
} /* extern "C" */
#endif

#endif /* XIYA_BUS_BROKER_H */
