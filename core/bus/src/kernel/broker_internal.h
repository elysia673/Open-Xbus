#ifndef XIYA_KERNEL_BROKER_INTERNAL_H
#define XIYA_KERNEL_BROKER_INTERNAL_H

#include "../bus_local.h"
#include "reactor.h"
#include "statistics.h"
#include "budget.h"

struct xbus_broker {
    char route_domain[33]; /* 只用于关联本实例的拓扑，不参与寻址 */
    struct xb_hot *hot;
    // 监听入口
    // pthread_t 为定位所用
    atomic_int listen_fd; /* Unix 入口; serve/cleanup 跨线程 */
    int reject_fd; /* 槽满时最多暂存一条等待握手的连接 */
    long long reject_until;
    xb_reactor *reactors;
    unsigned reactor_count;
    xbus_scheduler scheduler;
    struct {
        char name[XB_NAME_MAX + 1];
        xbus_module_policy policy;
    } policies[XB_MODULES_MAX]; /* lock 保护，仅握手时复制 */
    unsigned next_reactor; /* 仅接入线程轮转。 */
    atomic_int http_fd; /* HTTP 接入协议 */
    int http_port;
    int http_thread_started;
    pthread_t http_thread;
    atomic_int udp_fd; /* UDP 接入协议 */
    int udp_port;
    int udp_thread_started;
    pthread_t udp_thread;

    /* 接入层钩子 (C++ 接入层注册)。**注册**仍必须在 listen_http/udp 之前 (accept 线程创建时
     * 钩子已就位); **注销** (fn=NULL) 允许任何时候, 于是这两个字段必须原子 —— accept 线程
     * 无锁读, 普通写就是 data race。用 void* 承载函数指针: C11 的 _Atomic 套函数指针类型
     * 各编译器支持不一。读侧要求 fn 与 ctx 都非空才调用, 写侧注册时先存 ctx 再存 fn、
     * 注销时先清 fn 再清 ctx, 于是任何交错下都不会拿新 ctx 调旧 fn (最多回 503/detached
     * 错误信封, broker 无内置实现)。 */
    _Atomic(void *) access_fn;
    _Atomic(void *) access_ctx;
    /* 在途 hook 调用的读侧闸门。**原子指针只保证不拿新 ctx 调旧 fn, 不保证对象存活**:
     * 调用方读到非空后到真正调用之间没有互斥, 注销方紧接着销毁 ctx 就是 UAF。
     * 调用持读锁, 注销持写锁 -> 注销返回即保证无在途调用。
     * 锁序: 严禁在持 b->lock 时取本锁 (hook 内部可能反过来取 b->lock)。 */
    pthread_rwlock_t access_rw;

    // 关闭信号
    _Alignas(XB_CACHE_LINE) atomic_int running; /* 跨线程 set/read: 用原子, 避免 data race */
    atomic_int serve_active; /* serve 是否在跑 destroy 等它退出 */
    atomic_int cleaned;      /* 清理只做一次 */

    // 路径
    char path[108];

    _Alignas(XB_CACHE_LINE) pthread_mutex_t lock; /* 保护 conns 和注册表，修改路由还需暂停所有分片 */
    xb_connection_table connections;
    xb_module_table modules;
    // 不搬移的请求槽
    xb_pending pending[XB_PENDING_CAP];
    /* 按执行线程而非目标连接计数。停机释放 Reactor 后仍可读取。 */
    xb_counters counters[XBUS_BROKER_MAX_REACTORS];
    xb_budget out_budget;
    atomic_uint_fast64_t pressure_on, pressure_off, pressure_rejected;
    /* 只在复制 HTTP 快照时持锁，HTTP 热路径不取注册表锁。 */
    _Alignas(XB_CACHE_LINE) pthread_mutex_t access_health_lock;
    xb_http_health http_health;
    xb_protocol_meter *access_meters;
    /* F-06 接入层健康: 由网关写入, read target="health" 读取。 */
    _Alignas(XB_CACHE_LINE) atomic_int health_mqtt_enabled;
    atomic_int health_mqtt_connected;
    atomic_int health_proxy_count;
    /* F-06: 各设备上报的 watch 缺口/对账计数聚合, 由网关写入。 */
    atomic_uint_fast64_t health_watch_gaps;
    atomic_uint_fast64_t health_reconciles;
    atomic_int_fast64_t health_last_reconcile_ok_ms;
#ifdef XBUS_ENABLE_TRACE
    /* 在分片内遍历，暂停全部分片后修改。外部只能判断有无订阅者。 */
    _Alignas(XB_CACHE_LINE) _Atomic(xbus_trace *) traces;
    atomic_uint trace_readers;
    _Atomic(xbus_trace *) local_traces[XBUS_TRACE_MAX_READERS];
#endif
    uint64_t watch_gen; /* 注册表变更代数 (受 lock 保护); watch 事件携带, 跳号重快照 */
};

/* 仅注册表变更、断连、精确快照等全局操作需要暂停全部分片。 */
#ifndef NDEBUG
extern _Thread_local const xbus_broker *xb_registry_guard;
extern _Thread_local const xb_reactor *xb_shard_guard;
#define XB_ASSERT_ACCESS(r) assert(!(r)->broker || !atomic_load(&(r)->broker->serve_active) || \
    atomic_load(&(r)->broker->cleaned) || xb_registry_guard == (r)->broker || xb_shard_guard == (r))
#else
#define XB_ASSERT_ACCESS(r) ((void)0)
#endif

static inline void registry_lock(xbus_broker *b) {
#ifndef NDEBUG
    assert(!xb_registry_guard && !xb_shard_guard);
    xb_registry_guard = b;
#endif
    pthread_mutex_lock(&b->lock);
    for (unsigned i = 0; i < b->reactor_count; ++i)
        xb_access_pause(&b->reactors[i].access);
}

static inline void registry_unlock(xbus_broker *b) {
#ifndef NDEBUG
    assert(xb_registry_guard == b);
    xb_registry_guard = NULL;
#endif
    for (unsigned i = b->reactor_count; i; --i)
        xb_access_resume(&b->reactors[i - 1].access);
    pthread_mutex_unlock(&b->lock);
}

xb_reactor *xb_select_reactor_locked(xbus_broker *b);
xbus_module_policy xb_module_policy_locked(const xbus_broker *b, const char *name);
unsigned xb_executor_index(const xbus_broker *b);

static inline xb_counters *xb_local_stats(xbus_broker *b) {
    return &b->counters[xb_executor_index(b)];
}

void xb_broker_maintain(xbus_broker *b, long long now);

#endif
