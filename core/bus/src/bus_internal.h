/* core/bus/src/bus_internal.h — 总线内部声明 (纯 C, 不对外) */
#ifndef XIYA_BUS_INTERNAL_H
#define XIYA_BUS_INTERNAL_H

#include "xiya/bus/bus.h"
#include "xiya/bus/frame.h"
#include "bus_local.h"
#include "kernel/budget.h"
#include "kernel/message.h"
#include "kernel/transport.h"
#include "kernel/reactor_queue.h"
#include "kernel/timer_wheel.h"
#include "kernel/broker_models.h"
#include "kernel/slot_table.h"
#include "kernel/spsc.h"
#include "kernel/route_access.h"

#include "cJSON.h"

#include <pthread.h>
#include <stdatomic.h>
#include <stddef.h>
#include <stdint.h>

/* 防呆上限: 连接/模块/声明 op/pending (固定数组, 可读性优先) */
#define XB_OPS_MAX 32 /* 单模块可声明的 op 数上限 (method_id = 下标+1) */
/* 全局 pending 表容量，按 Reactor 数分片。
 * 允许编译期覆盖 (-DXB_PENDING_CAP=1024u), 自检里用小表把退化场景跑出来。 */
#ifndef XB_PENDING_CAP
#define XB_PENDING_CAP 65536u
#endif
/* 调用方**没声明** timeout_ms 时的兜底回收时限。声明了就以声明值为准 (见 xb_pending.expire_at):
 * timeout_ms 是调用方给的准确预算, 不该被内部另一道写死的机制悄悄作废。 */
#define XB_PENDING_TTL_MS (5 * 60 * 1000)
/* 宽限: 回复在调用方截止前一刻到达、但 broker 处理稍晚时, 别把配对提前回收掉。 */
#define XB_PENDING_GRACE_MS 5000
#define XB_OPEN_TIMEOUT_MS 5000            /* 连上后 5s 没 bus.open 就断开 */
/* F-07 目标模块侧业务去重: 只保留已完成结果 TTL; 进行中项永不因 TTL 过期。 */
#ifndef XB_OPERATION_DEDUP_CAPACITY
#define XB_OPERATION_DEDUP_CAPACITY 1024u
#endif
#ifndef XB_OPERATION_DEDUP_TTL_MS
#define XB_OPERATION_DEDUP_TTL_MS (10 * 60 * 1000)
#endif
#ifndef XB_OPERATION_DEDUP_MAX_BYTES
#define XB_OPERATION_DEDUP_MAX_BYTES (4u * 1024u * 1024u)
#endif
#ifndef XB_OPERATION_DEDUP_GLOBAL_BYTES
#define XB_OPERATION_DEDUP_GLOBAL_BYTES (32u * 1024u * 1024u)
#endif

#define XB_OPERATION_BUCKETS 256u
typedef struct xb_operation_cache {
    pthread_mutex_t mu;
    struct xb_operation_entry *head, *tail;
    /* 原链表维持淘汰顺序。首次去重时才分配按业务键索引的桶。 */
    struct xb_operation_entry **buckets, *active;
    size_t count;
    size_t in_flight;
    size_t bytes;
    long long oldest_completed_at; /* 最早完成时间的下界，只有存在完成项时才使用 */
} xb_operation_cache;

/* cache 随 channel 清零并初始化互斥锁。prepare 返回 1 时直接发送 cached，不调用 handler。 */
int xb_operation_prepare(xb_operation_cache *cache, const xbus_message *in, xbus_message *cached);
void xb_operation_complete(xb_operation_cache *cache, const xbus_message *reply);
void xb_operation_expire(xb_operation_cache *cache, long long now);
void xb_operation_clear(xb_operation_cache *cache);
void xb_operation_cancel(xb_operation_cache *cache, uint64_t req_id);
typedef struct xb_operation_stats {
    uint64_t lookups, hits, evictions, rejected;
    size_t bytes;
} xb_operation_stats;
xb_operation_stats xb_operation_stats_get(void);
uint64_t xb_reconnect_count(void);

/* F-01 第二阶段: 应用层心跳与租约默认值 (仅协商 XBUS_FEAT_HEARTBEAT 的模块连接启用)。
 * 租约必须显著大于心跳间隔加调度抖动, 否则健康的慢模块会被误删。可编译期覆盖做秒级回归。 */
#ifndef XB_HEARTBEAT_INTERVAL_MS
#define XB_HEARTBEAT_INTERVAL_MS 5000
#endif
#ifndef XB_LEASE_TIMEOUT_MS
#define XB_LEASE_TIMEOUT_MS 15000
#endif

/* 每连接出站队列上限: Broker 只入队, 由事件循环非阻塞写 socket。
 * 目标模块不读时最多囤这么多, 超了丢 notify / 让 request 回 UNAVAILABLE, 不会阻塞路由。 */
#define XB_OUT_MAX_MSGS 256
#define XB_OUT_MAX_BYTES (1024u * 1024u)
/* 同一模块可同时接收 32 个窗口。DATA 独立计量，预留平均 1 KiB
 * 一帧的头部和节点数；不预分配，实际编码长度仍扣全局数据预算。 */
#define XB_MODULE_MAX_STREAMS 32u
#define XB_STREAM_OUT_MAX_MSGS (XB_MODULE_MAX_STREAMS * (XBUS_STREAM_WINDOW_BYTES / 1024u))
#define XB_STREAM_OUT_MAX_BYTES (XB_MODULE_MAX_STREAMS * XBUS_STREAM_WINDOW_BYTES + \
    XB_STREAM_OUT_MAX_MSGS * (XBUS_FRAME_HEADER_SIZE + XBUS_FRAME_EXT_HEADER_SIZE))
/* 显式流每消费至少一个 CHUNK 才返还一次额度。双向流的 WINDOW 也可能同时积压。 */
#define XB_OUT_MAX_WINDOWS (XB_MODULE_MAX_STREAMS * (XBUS_STREAM_WINDOW_BYTES / XBUS_STREAM_CHUNK))
/* 每连接的出站对象池: 按需分配, 有界复用, 超额立即释放, 空闲由 serve 周期回收。 */
#ifndef XB_OUT_POOL_MAX_ITEMS
#define XB_OUT_POOL_MAX_ITEMS 4u
#endif
#ifndef XB_OUT_POOL_MAX_BYTES
#define XB_OUT_POOL_MAX_BYTES (64u * 1024u)
#endif
#ifndef XB_OUT_POOL_MAX_ITEM_BYTES
#define XB_OUT_POOL_MAX_ITEM_BYTES (16u * 1024u)
#endif
#ifndef XB_OUT_POOL_IDLE_MS
#define XB_OUT_POOL_IDLE_MS 30000u
#endif
/* Broker 全局数据帧出站预算: 防止大量慢连接各自囤满队列。计入排队与正在发送的
 * 数据帧; send 完成或失败时才释放。控制帧 (错误/握手/REGISTER_ACK) 不走该预算, 仍受
 * 每连接队列上限约束。可用编译期覆盖做小容量回归。 */
#ifndef XB_OUT_GLOBAL_MAX_BYTES
#define XB_OUT_GLOBAL_MAX_BYTES (64u * 1024u * 1024u)
#endif

_Static_assert(XB_OUT_GLOBAL_MAX_BYTES < SIZE_MAX, "reserved credit sentinel");

typedef enum { XB_OUT_DATA, XB_OUT_CONTROL, XB_OUT_STREAM, XB_OUT_WINDOW } xb_out_kind;

typedef struct xb_out_item {
    struct xb_out_item *next;
    size_t len;
    size_t capacity; /* 池化保留的实际分配容量, 不含 xb_out_item 头 */
    xb_out_kind kind; /* 仅普通数据和流 DATA 扣全局预算 */
    char data[]; /* C99 柔性数组 */
} xb_out_item;


/* 接入协议来源: 注册时由接入层记录, 不由客户端消息携带 */
typedef enum xb_transport {
    XB_TRANSPORT_UNIX = 0,
    XB_TRANSPORT_TCP = 1,
    XB_TRANSPORT_HTTP = 2,
    XB_TRANSPORT_UDP = 3
} xb_transport;


void *xb_aligned_zero(size_t bytes);

struct xb_conn {
    /* 位图归 Broker 连接所有，受路由表锁保护。 */
    int hot_slot;
    uint64_t outgoing, incoming, downstream;
    struct xb_shm *shared;
    struct xb_batch *inbox;
    int shared_fd, shared_peer;
    int ring_plus_one, pass_plus_one;
    uint64_t shared_used;
    unsigned shared_cursor;
    uint32_t *async_routes; /* 每个 Reactor 各自维护一张取件号哈希表，冲突沿 pending 链处理。 */
    int return_plus_one; /* 对端回包区的只读描述符，0 未协商 */
    char hot_group[33];
    xbus_channel *local_channel; /* 仅在本 Broker 热路径锁下借用 */
    atomic_uint_fast64_t stream_gid; /* 未协商取件索引的单流连接 */
    int fd;
    struct xbus_broker *broker;
    char name[XB_NAME_MAX + 1];
    xb_transport transport; /* 协议来源 (接入层填) */
    uint32_t feat;          /* 本连接握手 ack 里宣告的 capability 位 */
    uint32_t peer_feat;     /* 对端握手声明的 capability 位; 协商 = feat & peer_feat */
    int opened;             /* 握手完成后才允许业务请求 */
    int ready;              /* 路由门槛: 默认1; READY_GATE opt-in 起步0, READY 帧置1 */
    int watching;           /* bus.subscribe 订阅: 注册表变更推 NOTIFY (op=subscribe) */
    int no_watch;           /* 代理模块: 不触发 watch 事件 (防环) */
    int forward_only;       /* 远端代理透传 state，普通 no_watch 模块仍由本地 Broker 应答 */
    char module_version[XBUS_MODULE_VERSION_MAX + 1];
    char auth_identity[XBUS_MQTT_IDENTITY_MAX + 1]; /* mTLS 网关代理认证身份; 空 = 非 mTLS 代理 */
    int framed;             /* 握手完成后切到二进制帧 */
    uint32_t verbs;         /* 模块注册时声明的固定 verb 位 */
    uint32_t mid;           /* broker 分配的模块 ID (0 = 非模块); 数值化寻址用 */
    int proto_ver;          /* 握手协商出的协议版本 */
    uint32_t seq_out;       /* 本连接出站帧单调序号, 2^32 回绕 (与帧头 u32 对齐) */
    uint32_t seq_in_last;   /* 对端最近一帧序号 (只记录不强制, 供诊断) */
    /* 模块 op 表: 声明顺序即 method_id (下标+1) */
    char ops[XB_OPS_MAX][XB_NAME_MAX + 1];
    int op_count;
    char *contract_json; /* 模块握手声明的 JSON object 副本; NULL = 未声明 */

    /* conns[] 与事件循环各持一份，路由在分片访问期间借用。摘除注册和 pending、
     * 注销事件并排空或丢弃出站队列后才释放循环引用。refs 受 b->lock 保护。 */
    int refs;
    int conn_slot; /* 在 conns 中的下标，摘除时由末项补位。 */
    xb_reader *reader;

    xb_reactor *owner; /* 在发布前指定，直至释放不变。 */
    int detached; /* 受 b->lock 保护，已摘路由，禁止跨线程投递。 */
    atomic_uint inbox_events; /* 从 0 变为非零的生产者独占入链权。 */
    uintptr_t inbox_next; /* 发布前由生产者写，摘链后由 owner 使用，清空事件后可复用。 */

    /* 以下调度字段、fd 和 reader 仅由 owner 操作。 */
    int local_slot;
    struct xb_conn *ready_next;
    unsigned events;
    int write_blocked;
    long long open_until;
    long long drain_until; /* 非零表示已摘路由，只允许排空剩余输出 */
    long long write_until;
    size_t write_off;

    /* 队首保留到整帧写完，短写期间仍计入出站预算。 */
    pthread_mutex_t qlock;
    xb_out_item *qhead;
    xb_out_item *qtail;
    int qcount;
    unsigned stream_qcount; /* 同一 FIFO 中的流 DATA，均由 qlock 保护 */
    unsigned window_qcount; /* 固定帧头长度的 WINDOW */
    size_t qbytes;
    size_t stream_qbytes;
    /* 已发送帧的空闲对象池; 全部字段受 qlock 保护。 */
    xb_out_item *out_free;
    size_t out_free_count;
    size_t out_free_bytes;
    long long out_pool_idle_since;
    uint64_t out_pool_allocations;
    uint64_t out_pool_reuses;
    uint64_t out_pool_frees;
    int closing; /* 停止入队 */

    /* F-01 第二阶段: 应用层心跳与租约 (仅协商 XBUS_FEAT_HEARTBEAT 的连接启用)。
     * last_seen_ms 用单调时钟; 任何完整且合法的入站帧都刷新它 —— 不能按任意字节刷新,
     * 否则持续滴半帧字节的异常对端可永久续租。半帧 deadline 仍独立保留。 */
    _Atomic int64_t last_seen_ms;
    int heartbeat_interval_ms; /* 0 = 未协商心跳 */
    int lease_timeout_ms;
    /* 以本连接为 target 的在途 pending 条数 (不同分片并发增减，由 pending_put/erase 维护)。
     * 租约是**空闲**检测器: 模块正在执行我们派下去的请求时, worker 阻塞在 handler 里发不出
     * PING —— 网关内部代理等 MQTT 回包最长 10 分钟就是这个形状。慢不等于死, 这些请求由
     * 调用方预算 (xb_pending_expire) 负责失败与摘除; 摘除后若仍无入站帧, 下一轮照常回收。 */
    xb_inflight inflight[XBUS_BROKER_MAX_REACTORS]; /* 各自由对应分片维护 */
#ifdef XBUS_ENABLE_TRACE
    unsigned trace_mask;
    struct { uint32_t target; uint16_t symbols; } trace[XBUS_TRACE_MAX_READERS];
#endif
};

/* 每对 Reactor 一条单生产者队列。只保存来源 MID，不能把连接指针或
 * 解码缓冲区借到下一轮 I/O。大回复仍由有界帧路径完成。 */
enum { XB_COMPLETIONS = 64, XB_INLINE_REPLY = 4096 };
typedef struct {
    uint64_t ticket;
    uint32_t mid;
    int code;
    size_t len;
    char bytes[XB_INLINE_REPLY + 1];
} xb_completion;
typedef struct {
    xb_spsc cursor;
    _Alignas(XB_CACHE_LINE) xb_completion items[XB_COMPLETIONS];
} xb_completion_ring;
_Static_assert((XB_COMPLETIONS & (XB_COMPLETIONS - 1)) == 0, "ring capacity must divide cursor range");

struct xb_reactor {
    struct xbus_broker *broker;
    pthread_t thread;
    int epfd; /* epoll 或 kqueue 实例，poll 回退路径为 -1 */
    int wake_read, wake_write; /* Linux eventfd，其他平台非阻塞管道。 */
    unsigned index;

    /* 每个来源独占一条缓存行。本线程直入 ready，自身的下标留给外部生产者。 */
    xb_reactor_inbox inbox[XBUS_BROKER_MAX_REACTORS];

    /* 每个分片占用全局 pending 表中的连续区间。跨线程回复按 gid 定位分片。 */
    xb_route_access access;
    xb_pending *pending;
    xb_slot_table slots;
    xb_timer_wheel wheel;
    xb_completion_ring *results;
    atomic_uint result_sources;
    unsigned previous_owner; /* 上一次跨核响应的目的分片 + 1 */

    /* 以下字段只有本线程读写。 */
    _Alignas(XB_CACHE_LINE) unsigned wake_mask; /* 本轮需要唤醒的其他 Reactor，离开分片后再写 fd。 */
    int live_count;
    xb_ready_queue ready;
    xb_conn *live[XB_CONNS_MAX];
    _Alignas(XB_CACHE_LINE) char decode_scratch[XBUS_MAX_MESSAGE];
};

typedef struct {
    _Alignas(XB_CACHE_LINE) atomic_uint_fast64_t requests;
    atomic_uint_fast64_t replies, notifies, errors;
    atomic_uint_fast64_t drops; /* 无目标或 REQUEST/REPLY/控制帧投递失败 */
    atomic_uint_fast64_t notify_drops; /* 有目标但 NOTIFY 投递失败 */
} xb_counters;

_Static_assert(sizeof(xb_counters) == XB_CACHE_LINE, "one counter group per line");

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
    /* 只在复制 HTTP 快照时持锁，HTTP 热路径不取注册表锁。 */
    _Alignas(XB_CACHE_LINE) pthread_mutex_t http_health_lock;
    xb_http_health http_health;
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

/* 每次只访问一个分片。退出后不能继续使用借来的目标、op 或 pending。 */
void xb_route_enter(xb_reactor *r);
void xb_route_leave(xb_reactor *r);

/* 仅注册表变更、断连、精确快照等全局操作需要暂停全部分片。 */
static inline void registry_lock(xbus_broker *b) {
    pthread_mutex_lock(&b->lock);
    for (unsigned i = 0; i < b->reactor_count; ++i)
        xb_access_pause(&b->reactors[i].access);
}

static inline void registry_unlock(xbus_broker *b) {
    for (unsigned i = b->reactor_count; i; --i)
        xb_access_resume(&b->reactors[i - 1].access);
    pthread_mutex_unlock(&b->lock);
}

/* ---- bus_out_pool.c ---- */
/* 以下池操作均须持 c->qlock; clear 只能在连接已停止收发后调用。 */
xb_out_item *xb_out_pool_take_locked(xb_conn *c, size_t len);
void xb_out_pool_recycle_locked(xb_conn *c, xb_out_item *it);
void xb_out_pool_trim_locked(xb_conn *c, long long now);
void xb_out_pool_clear(xb_conn *c);

/* ---- bus_conn_io.c ---- */
/* 允许跨线程入队，只有 owner 发送。分片内可取 qlock，禁止反向进入分片。收件箱采用原子发布。 */
xbus_code xb_conn_enqueue_locked(xb_conn *c, const void *data, size_t len); /* 数据帧; 须持 qlock */
xbus_code xb_conn_enqueue_control_locked(xb_conn *c, const void *data, size_t len); /* 控制帧; 须持 qlock */
xbus_code xb_conn_send_bytes(xb_conn *c, const void *data, size_t len);
xbus_code xb_conn_send_line(xb_conn *c, const char *line); /* 仅握手阶段 */
xbus_code xb_conn_send_message(xb_conn *c, xbus_message *m);
xbus_code xb_conn_forward(xb_conn *c, xbus_message *m, long long deadline,
                          const xb_field_view *validated_body);
xbus_code xb_conn_send_control_message(xb_conn *c, xbus_message *m);
xbus_code xb_conn_send_control_line(xb_conn *c, const char *line);
void xb_conn_abort(xb_conn *c); /* 控制帧无法入队: 关连接, 由事件循环清理 pending */
typedef enum {
    XB_FLUSH_ERROR = -1, XB_FLUSH_EMPTY, XB_FLUSH_BLOCKED, XB_FLUSH_YIELD
} xb_flush_result;
xb_flush_result xb_conn_flush(xb_conn *c);
void xb_conn_discard(xb_conn *c);
static inline int xb_out_reserve(xbus_broker *b, unsigned index, size_t len) {
    return xb_budget_reserve(&b->out_budget, index, len);
}
static inline void xb_out_release(xbus_broker *b, unsigned index, size_t len) {
    xb_budget_release(&b->out_budget, index, len);
}
static inline size_t xb_out_backlog_bytes(xbus_broker *b) {
    return xb_budget_used(&b->out_budget);
}
void xb_send_error(xb_conn *c, uint64_t id, int has_id, int code);

/* ---- bus_reactor.c ---- */
enum { XB_IO_READ = 1, XB_IO_WRITE = 2, XB_IO_ABORT = 4 };
void xb_reactors_destroy(xbus_broker *b);
int xb_reactor_listen(xbus_broker *b, int fd);
void xb_reactor_schedule(xb_conn *c, unsigned events);
void xb_reactor_run(xbus_broker *b);
void xb_broker_add_conn(xbus_broker *b, int cfd, xb_transport tr);
void xb_conn_free(xb_conn *c);

/* ---- bus_broker.c ---- */
int xb_conn_read_ready(xb_conn *c);
void xb_conn_cleanup(xbus_broker *b, xb_conn *c);
unsigned xb_executor_index(const xbus_broker *b);

static inline xb_counters *xb_local_stats(xbus_broker *b) {
    return &b->counters[xb_executor_index(b)];
}

void xb_broker_maintain(xbus_broker *b, long long now);

/* 注册表锁 -> 本地路径锁。回调、等待和网络 I/O 均不持注册表锁。 */
/* Unix 握手时协商的单向共享请求区。模块只拿到只读描述符。 */
#define XB_RING_CAP 64u
#define XB_SHM_SLOTS XB_RING_CAP
#define XB_RING_WAKE 0x58425233u
#define XB_RING_TAG (UINT64_C(3) << 62)
#define XB_ALL_SLOTS (XB_SHM_SLOTS + XB_RING_CAP)
#define XB_SHM_BYTES 16384u
#define XB_RPC_CANCEL 0x58424331u
#define XB_SHM_CONFIRM 0x58425331u
struct xb_shm;
void xb_instance_id(char out[33]);
const char *xb_shm_group(void);
struct xb_shm *xb_shm_create(int *readonly_fd);
struct xb_shm *xb_shm_receive(int fd);
void xb_shm_free(struct xb_shm *area);
size_t xb_shm_size(void);
typedef struct { uint64_t ticket; uint32_t count; int32_t code; } xb_ring_event;
int xb_ring_send(int fd, const xb_ring_event *event);
void xb_ring_open(xb_conn *c);
int xb_shm_return_valid(int fd);
xbus_code xb_shm_snapshot(int fd, unsigned slot, uint64_t ticket, char *copy, size_t *len);
void xb_hot_count_reply(xb_conn *c);
void xb_shm_write(struct xb_shm *, unsigned slot, uint64_t gid, const char *body, size_t len);
xbus_code xb_shm_read(struct xb_shm *, unsigned slot, xbus_message *m);
void xb_hot_activate(xb_conn *c);
xbus_code xb_conn_ring_wake(xb_conn *, uint64_t first, unsigned count);
void xb_ring_write(struct xb_shm *, uint64_t id, const char *src, const xb_submission *);
xbus_code xb_ring_read(struct xb_shm *, uint64_t id, const char *dst, xbus_message *, long long *);
void xb_ring_reply(xb_conn *, const xbus_message *, unsigned);
void xb_hot_free_inbox(xb_conn *);
unsigned xb_hot_share(xb_pending *p, uint32_t method, uint32_t schema, const xbus_message *m,
                      size_t len, long long deadline);
void xb_hot_return(xb_pending *p);
xbus_code xb_conn_send_slot(xb_conn *c, xbus_message *m, long long deadline, unsigned slot);
struct xb_hot *xb_hot_create(xbus_broker *b);
void xb_hot_destroy(struct xb_hot *hot);
void xb_hot_bind(xb_conn *c, const cJSON *hello);
void xb_hot_refresh(xb_conn *c, int publish);
void xb_hot_unbind(xb_conn *c);
int xb_hot_inflight(const xb_conn *c);
void xb_hot_maintain(xbus_broker *b, long long now);
size_t xb_cache_snapshot(const xbus_broker *, xbus_json_cache_stats *, size_t cap, size_t *budget);
#define XB_HOT_TICKET (UINT64_C(1) << 63)
unsigned xb_hot_pending(const xbus_broker *b);

/* ---- net.c ---- */
long long xb_now_ms(void); /* CLOCK_MONOTONIC 毫秒 (broker/pending/net 共用) */
void xb_set_nosigpipe(int fd);
/* 总线帧 socket 一律非阻塞 —— 写侧墙钟 deadline 的前提。
 * 不能用 SO_SNDTIMEO 代替: macOS 上它对 AF_UNIX 不生效, 而 poll(POLLOUT) 只保证
 * "有一点空间", 阻塞 fd 上 send(整帧) 会一直等到写完, deadline 检查轮不到。 */
int xb_set_nonblock(int fd);
/* 读一整帧; *frame 指向 r->buf (下次读失效), *frame_len 为 total_len */
xbus_code xb_reader_read_frame(xb_reader *r, const uint8_t **frame, size_t *frame_len,
                               int timeout_ms);
/* 成功 *line 指向 r->buf (下次读失效); 空行返回 XBUS_ERR_INVALID_ARG */
xbus_code xb_reader_read(xb_reader *r, char **line, int timeout_ms);
/* 成功返回 XBUS_OK 并写 *out_fd; 失败返回错误码 */
xbus_code xb_connect_unix(const char *path, int *out_fd);
xbus_code xb_connect_unix_until(const char *path, int *out_fd, long long deadline);
xbus_code xb_connect_tcp(const char *host, int port, int *out_fd);

/* ---- rpc.c ---- */
/* 统一解析出口 (便于将来换解析器/加指标)。无锁: vendored cJSON 的 global_error 已改
 * 线程局部 (见 third_party/cJSON/cJSON.c 顶部注释), 并发 parse/print 没有共享可变状态。 */
cJSON *xb_json_parse(const char *text);
/* JSON-RPC 数字 id -> uint64。cJSON 用 double 承载数字, 负数/小数/超出 2^53 都不是
 * 合法 id; 直接 (uint64_t)valuedouble 是 UB (float-cast-overflow), 必须先判范围。
 * 返回 1 并写 *out = 合法 id; 返回 0 = item 不是合法数字 id。 */
int xb_json_id(const cJSON *item, uint64_t *out);
/* op 名/ops 表统一校验: 字符集与 validate_op 一致, 重复 op 拒 (method_id 歧义) */
xbus_code xb_ops_validate(const char *const *ops, int n);
uint32_t xb_verb_bit(const char *name);
xbus_code xb_module_contract_validate(uint32_t verbs, const char *const *ops, int n);
xbus_code xb_module_version_validate(const char *version);
xbus_code xb_contract_validate(const char *json);

/* JSON-RPC 只剩这一条编码路径: broker 在握手前/帧解码失败时回错误行。
 * 完整的 JSON-RPC request/reply codec 已随二进制帧迁移删除 (内部协议不含 JSON)。 */
char *xb_rpc_error_line(uint64_t id, int has_id, int code);

/* ---- bus_frame_msg.c ---- */
/* 仅供 Broker 同步分发。DATA 正文借用原帧，文本借用 decode_scratch，不可释放。 */
xbus_code xb_frame_unpack_borrowed(const xb_indexed_frame *frame, xbus_message *m,
                                   long long *deadline, xb_reactor *r);

xbus_code xb_frame_write(const xb_frame_plan *plan, uint16_t version, uint8_t *out, size_t cap);

/* 仅借用本次解码成功的原帧或 SDK 生成的只读正文，普通编码传 NULL。 */
xbus_code xb_frame_encode_routed(const xbus_message *m, uint16_t version, long long deadline,
                                 uint8_t *out, size_t out_cap, size_t *out_len,
                                 const xb_field_view *validated_body);

/* 保留相对预算以兼容旧端点。绝对时刻不进入公共 ABI，也不跨 MQTT 发送。 */
xbus_code xb_frame_encode_until(const xbus_message *m, uint16_t version, long long deadline,
                                uint8_t *out, size_t out_cap, size_t *out_len);
xbus_code xb_frame_decode_local(const uint8_t *data, size_t len, xbus_message *m,
                                size_t *consumed, long long *deadline);
static inline int xb_refresh_budget(xbus_message *m, long long deadline) {
    if (!deadline) return 1;
    long long left = deadline - xb_now_ms();
    if (left <= 0) return 0;
    if (left < m->timeout_ms) m->timeout_ms = (uint32_t)left;
    return 1;
}

/* xbus_message <-> binary frame (payload TLV) */
xbus_code xb_frame_encode_message(const xbus_message *m, uint8_t *out, size_t out_cap,
                                  size_t *out_len);
/* 显式帧版本版本 (连接层传协商值) */
xbus_code xb_frame_encode_message_version(const xbus_message *m, uint16_t version,
                                          uint8_t *out, size_t out_cap, size_t *out_len);
xbus_code xb_frame_decode_message(const uint8_t *data, size_t data_len, xbus_message *m,
                                  size_t *consumed);

#endif /* XIYA_BUS_INTERNAL_H */
