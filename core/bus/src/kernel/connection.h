#ifndef XIYA_KERNEL_CONNECTION_H
#define XIYA_KERNEL_CONNECTION_H

#include "kernel_limits.h"
#include "registry.h"
#include "message.h"
#include "transport.h"
#include "transaction.h"
#include <pthread.h>
#include <stdatomic.h>

typedef struct xb_conn xb_conn;
typedef struct xb_reactor xb_reactor;

typedef enum { XB_OUT_DATA, XB_OUT_CONTROL, XB_OUT_STREAM, XB_OUT_WINDOW } xb_out_kind;

typedef struct xb_out_item {
    struct xb_out_item *next;
    size_t len;
    size_t capacity; /* 池化保留的实际分配容量, 不含 xb_out_item 头 */
    xb_out_kind kind; /* 仅普通数据和流 DATA 扣全局预算 */
    uint64_t source, ticket;
    long long deadline;
    uint32_t sequence;
    unsigned weight, credit;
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
    xbus_module_policy policy; /* 发布后只读 */
    atomic_uint pending_used, streams_used;
    /* 旧 MID 撤销时先清光在途事务，之后才允许复用模块地址。 */
    atomic_uint per_target[XB_MODULES_MAX];
    struct xb_rate_bucket {
        uint32_t mid, milli_tokens;
        long long last_ms;
    } rates[XB_MODULES_MAX]; /* 仅调用连接的 owner 在入站分派时更新 */
    uint64_t connection_id; /* 发布后不变，排队不持有来源连接指针 */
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
    size_t data_qbytes; /* 只计 RPC 和流数据，控制帧不占模块配额 */
    size_t stream_qbytes;
    int backpressured;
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
    /* 以本连接为 target 的在途 pending 条数 (不同分片并发增减，由 pending_put/del 维护)。
     * 租约是**空闲**检测器: 模块正在执行我们派下去的请求时, worker 阻塞在 handler 里发不出
     * PING —— 网关内部代理等 MQTT 回包最长 10 分钟就是这个形状。慢不等于死, 这些请求由
     * 调用方预算 (xb_pending_expire) 负责失败与摘除; 摘除后若仍无入站帧, 下一轮照常回收。 */
    xb_inflight inflight[XBUS_BROKER_MAX_REACTORS]; /* 各自由对应分片维护 */
#ifdef XBUS_ENABLE_TRACE
    unsigned trace_mask;
    struct { uint32_t target; uint16_t symbols; } trace[XBUS_TRACE_MAX_READERS];
#endif
};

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
xbus_code xb_conn_forward(xb_conn *c, uint64_t source, xbus_message *m, long long deadline,
                          const xb_field_view *validated_body);
xbus_code xb_conn_send_control_message(xb_conn *c, xbus_message *m);
xbus_code xb_conn_send_control_line(xb_conn *c, const char *line);
void xb_conn_abort(xb_conn *c); /* 控制帧无法入队: 关连接, 由事件循环清理 pending */
typedef enum {
    XB_FLUSH_ERROR = -1, XB_FLUSH_EMPTY, XB_FLUSH_BLOCKED, XB_FLUSH_YIELD
} xb_flush_result;
void xb_fair_schedule(xb_conn *c); /* owner 持 qlock，且队首尚未写入 */
xb_flush_result xb_conn_flush(xb_conn *c);
void xb_conn_discard(xb_conn *c);

void xb_send_error(xb_conn *c, uint64_t id, int has_id, int code);

void xb_conn_free(xb_conn *c);

/* ---- bus_broker.c ---- */
int xb_conn_read_ready(xb_conn *c);
void xb_conn_cleanup(xbus_broker *b, xb_conn *c);

#endif
